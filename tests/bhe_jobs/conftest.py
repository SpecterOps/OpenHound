import base64
import gzip
import hashlib
import json
from concurrent.futures import Future
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from queue import Queue
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
import requests
from fastapi import FastAPI, Request, Response
from fastapi.testclient import TestClient

from openhound.core.clients import bloodhound, bloodhound_enterprise
from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.core.models.graph import Graph
from openhound.scheduler import cloud_jobs
from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.service import Service

from .helpers import CLAIMED_PARAMS, COLLECTOR_SECRETS, load_json


@pytest.fixture
def mock_bloodhound_api():
    """Mimic the BloodHound API to fully test the requests made by the client.

    Returns:
        TestClient: A TestClient instance for the mocked BloodHound API.
    """
    app = FastAPI()

    app.state.job_started = False
    app.state.job_ended = False
    app.state.end_payload = None
    app.state.collector_job_end_requests = []
    app.state.collector_job_end_statuses = []
    app.state.collector_job_claim_requests = []
    app.state.collector_job_claim_statuses = []
    app.state.collector_job_stateful_claims = False
    app.state.collector_job_active_id = None
    app.state.collector_job_lost_claim_responses = 0
    app.state.collector_job_claim_response = load_json(
        "collector_jobs_available_with_job.json"
    )["data"]["jobs"][0]
    app.state.managed_events = []
    app.state.collector_job_start_requests = []
    app.state.collector_job_start_statuses = []
    app.state.collector_job_heartbeat_requests = []
    app.state.collector_job_heartbeat_statuses = []
    app.state.collector_job_heartbeat_authorizations = []
    app.state.collector_job_clock = lambda: datetime.now(UTC)
    app.state.collector_job_claim_ttl = timedelta(minutes=15)
    app.state.start_payload = None
    app.state.jobs_available_requests = 0
    app.state.jobs_current_requests = 0
    app.state.collector_job_queue_requests = []
    app.state.collector_job_queue_response = load_json(
        "collector_jobs_available_empty.json"
    )
    app.state.collector_job_queue_error_status = None
    app.state.client_update_payload = None
    app.state.ingest_requests = 0
    app.state.ingested_edges = 0
    app.state.management_operations = []
    app.state.management_available_requests = 0
    app.state.operation_started = False
    app.state.operation_ended = False
    app.state.operation_start_payload = None
    app.state.operation_end_payload = None
    app.state.operation_completed_by_artifact_upload = False
    app.state.bundle_content = None
    app.state.artifact_create_payload = None
    app.state.uploaded_parts = []
    app.state.artifact_completed = False
    app.state.ingested_nodes = 0
    app.state.ingested_edge_properties = []
    app.state.managed_ingest_requests = []
    app.state.managed_ingest_statuses = []
    app.state.managed_ingested_nodes = 0
    app.state.managed_ingested_edges = 0

    @app.get("/api/v2/jobs/available")
    async def jobs_available():
        app.state.jobs_available_requests += 1
        if not app.state.job_started:
            return load_json("jobs_available_with_job.json")
        return load_json("jobs_available_empty.json")

    @app.get("/api/v2/jobs/current")
    async def jobs_current():
        app.state.jobs_current_requests += 1
        return Response(status_code=404)

    @app.get("/api/v2/collie-job-queue/available")
    async def collector_job_queue(request: Request):
        query_params = dict(request.query_params)
        query_params["sort_by"] = request.query_params.getlist("sort_by")
        app.state.collector_job_queue_requests.append(query_params)
        if app.state.collector_job_queue_error_status is not None:
            return Response(status_code=app.state.collector_job_queue_error_status)
        if app.state.collector_job_stateful_claims:
            jobs = [
                job
                for job in app.state.collector_job_queue_response["data"]["jobs"]
                if job["id"] != app.state.collector_job_active_id
            ]
            return {
                "count": len(jobs),
                "skip": 0,
                "limit": 1,
                "data": {"jobs": jobs[:1]},
            }
        return app.state.collector_job_queue_response

    @app.post("/api/v2/jobs/start")
    async def start_job(body: dict):
        app.state.job_started = True
        app.state.start_payload = body
        return load_json("job_start.json")

    @app.post("/api/v2/collie-job-queue/{job_id}/claim")
    async def claim_collector_job(job_id: str, request: Request):
        app.state.managed_events.append("claim")
        app.state.collector_job_claim_requests.append(
            {"job_id": job_id, "body": await request.body()}
        )
        if app.state.collector_job_claim_statuses:
            status = app.state.collector_job_claim_statuses.pop(0)
            if status != 200:
                return Response("raw-provider-secret", status_code=status)
        if app.state.collector_job_stateful_claims:
            if app.state.collector_job_active_id not in (None, job_id):
                return Response("raw-provider-secret", status_code=409)
            if (
                app.state.collector_job_active_id == job_id
                and app.state.collector_job_claim_response["status"] == "running"
            ):
                return Response("raw-provider-secret", status_code=409)
            app.state.collector_job_active_id = job_id
            if app.state.collector_job_lost_claim_responses:
                app.state.collector_job_lost_claim_responses -= 1
                # BHE has committed the assignment, but its response is lost.
                raise requests.Timeout("raw-provider-secret")
        return {"data": {"job": app.state.collector_job_claim_response}}

    @app.post("/api/v2/jobs/end")
    async def end_job(body: dict):
        app.state.job_ended = True
        app.state.end_payload = body
        return load_json("job_end.json")

    @app.post("/api/v2/collie-job-queue/{job_id}/end")
    async def end_collector_job(job_id: str, body: dict):
        app.state.managed_events.append("end")
        app.state.collector_job_end_requests.append({"job_id": job_id, "body": body})
        status = (
            app.state.collector_job_end_statuses.pop(0)
            if app.state.collector_job_end_statuses
            else 200
        )
        return Response(
            "raw-provider-secret" if status != 200 else "", status_code=status
        )

    @app.post("/api/v2/collie-job-queue/{job_id}/start")
    async def start_collector_job(job_id: str, request: Request):
        app.state.collector_job_start_requests.append((job_id, await request.body()))
        if app.state.collector_job_start_statuses:
            status = app.state.collector_job_start_statuses.pop(0)
            if status != 200:
                return Response("raw-provider-secret", status_code=status)
        if app.state.collector_job_stateful_claims:
            if app.state.collector_job_active_id != job_id:
                return Response("raw-provider-secret", status_code=404)
            job = app.state.collector_job_claim_response
            if job["status"] != "running":
                now = app.state.collector_job_clock()
                if (
                    job["status"] != "claimed"
                    or datetime.fromisoformat(job["claim_expires_at"]) <= now
                ):
                    return Response("raw-provider-secret", status_code=409)
                job["status"] = "running"
                job["claim_expires_at"] = (
                    now + app.state.collector_job_claim_ttl
                ).isoformat()
        return Response(status_code=200)

    @app.post("/api/v2/collie-job-queue/{job_id}/heartbeat")
    async def heartbeat_collector_job(job_id: str, request: Request):
        state = app.state
        state.managed_events.append("heartbeat")
        state.collector_job_heartbeat_requests.append((job_id, await request.body()))
        state.collector_job_heartbeat_authorizations.append(
            request.headers["authorization"]
        )
        if state.collector_job_heartbeat_statuses:
            status = state.collector_job_heartbeat_statuses.pop(0)
            if isinstance(status, Exception):
                raise status
            if status != 200:
                return Response("raw-provider-secret", status_code=status)
        if state.collector_job_stateful_claims:
            job = state.collector_job_claim_response
            if state.collector_job_active_id != job_id or job["status"] not in (
                "claimed",
                "running",
            ):
                return Response(status_code=404)
            job["claim_expires_at"] = (
                state.collector_job_clock() + state.collector_job_claim_ttl
            ).isoformat()
        return Response(status_code=200)

    @app.post("/api/v2/ingest")
    async def ingest(request: Request):
        app.state.ingest_requests += 1
        body = await request.body()
        decompressed = gzip.decompress(body)
        app.state.ingested_edge_properties.extend(
            edge["properties"] for edge in json.loads(decompressed)["graph"]["edges"]
        )
        validate_graph = Graph.model_validate_json(decompressed)
        app.state.ingested_nodes += len(validate_graph.graph.nodes)
        app.state.ingested_edges += len(validate_graph.graph.edges)
        return {"status": "success"}

    @app.post("/api/v2/collie-job-queue/{job_id}/ingest")
    async def ingest_managed_job(job_id: str, request: Request):
        assert not app.state.collector_job_end_requests
        assert request.headers["content-type"] == "application/json"
        graph = Graph.model_validate_json(await request.body())
        app.state.managed_ingest_requests.append(job_id)
        app.state.managed_events.append("ingest")
        if app.state.managed_ingest_statuses:
            status = app.state.managed_ingest_statuses.pop(0)
            if status != 202:
                return Response("raw-provider-secret", status_code=status)
        app.state.managed_ingested_nodes += len(graph.graph.nodes)
        app.state.managed_ingested_edges += len(graph.graph.edges)
        return Response(status_code=202)

    @app.put("/api/v2/clients/update")
    async def update_client(body: dict):
        app.state.client_update_payload = body
        return {"status": "success"}

    @app.get("/api/v2/clients/management/available")
    async def management_available():
        app.state.management_available_requests += 1
        return {"data": app.state.management_operations}

    @app.post("/api/v2/clients/management/start")
    async def start_operation(body: dict):
        app.state.operation_started = True
        app.state.operation_start_payload = body
        return {
            "data": {
                "id": body["operation_id"],
                "client_id": "client-123",
                "artifact_id": None,
                "type": "support_bundle",
                "status": "running",
                "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-01T00:00:00Z",
                "execution_time": "2026-01-01T00:00:00Z",
            }
        }

    @app.post("/api/v2/clients/management/artifacts")
    async def create_artifact_upload(body: dict):
        app.state.artifact_create_payload = body
        return {
            "data": {
                "artifact_id": "artifact-123",
                "client_id": "client-123",
                "storage_key": "client-123--openhound-faker_support_bundle_2026-01-01_00-00-00.zip",
                "status": "pending",
                "part_size": body["part_size"],
                "part_count": body["part_count"],
                "missing_parts": list(range(1, body["part_count"] + 1)),
                "management_operation": {
                    "id": body["operation_id"],
                    "client_id": "client-123",
                    "artifact_id": "artifact-123",
                    "type": "support_bundle",
                    "status": "running",
                    "requested_by_user_id": None,
                    "created_at": "2026-01-01T00:00:00Z",
                    "updated_at": "2026-01-01T00:00:00Z",
                    "started_at": "2026-01-01T00:00:00Z",
                    "completed_at": None,
                    "execution_time": "2026-01-01T00:00:00Z",
                },
            }
        }

    @app.post("/api/v2/clients/management/artifacts/{artifact_id}/parts/{part_number}")
    async def upload_artifact_part(
        artifact_id: str, part_number: int, request: Request
    ):
        content = await request.body()
        checksum = base64.b64encode(hashlib.sha256(content).digest()).decode("ascii")
        assert request.headers["content-digest"] == f"sha-256=:{checksum}:"
        app.state.uploaded_parts.append((artifact_id, part_number, content))
        return Response(status_code=200)

    @app.post("/api/v2/clients/management/artifacts/{artifact_id}/complete")
    async def complete_artifact_upload(artifact_id: str, body: dict):
        app.state.artifact_completed = body["operation_id"] is not None
        # BHE completes the associated management operation as part of this endpoint.
        app.state.operation_completed_by_artifact_upload = True
        return Response(status_code=204)

    @app.post("/api/v2/clients/management/end")
    async def end_operation(body: dict):
        app.state.operation_ended = True
        app.state.operation_end_payload = body
        return {
            "data": {
                "id": body["operation_id"],
                "client_id": "client-123",
                "artifact_id": "artifact-123",
                "type": "support_bundle",
                "status": body["status"],
                "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-01T00:00:00Z",
                "execution_time": "2026-01-01T00:00:00Z",
            }
        }

    return TestClient(app)


@pytest.fixture
def make_service(mock_bloodhound_api, monkeypatch, request):
    """Build either scheduler mode with the same fake BHE API and executor."""
    monkeypatch.setattr(bloodhound.openhound, "__version__", "0.3.0rc1")

    class DummyExecutor:
        def __init__(self, *args, **kwargs):
            self.submitted = []
            self._processes = {}

        def submit(self, *args, **kwargs):
            future = Future()
            self.submitted.append((args, kwargs, future))
            return future

        def shutdown(self, *args, **kwargs):
            return None

    def mock_request(method, url, **kwargs):
        if "data" in kwargs:
            body = kwargs.pop("data")
            kwargs["content"] = body.read() if hasattr(body, "read") else body
        # TestClient has no socket timeout. Boundary tests still capture the
        # original requests kwargs before this in-process transport adapter.
        kwargs.pop("timeout", None)
        parsed_url = urlsplit(url)
        path = parsed_url.path
        if parsed_url.query:
            path = f"{path}?{parsed_url.query}"
        if method.upper() not in {"GET", "POST", "PUT"}:
            raise AssertionError(f"Unhandled method: {method}")
        return mock_bloodhound_api.request(method, path, **kwargs)

    @contextmanager
    def complete_request(send, body):
        # Keep the signed request in-process so it reaches the FastAPI mock.
        send(body)
        yield lambda timeout: True

    monkeypatch.setattr("requests.request", mock_request)
    monkeypatch.setattr(scheduler_worker, "ProcessPoolExecutor", DummyExecutor)
    monkeypatch.setattr(
        scheduler_worker.openhound_logging,
        "WorkerLogRouter",
        lambda context: SimpleNamespace(
            queue=None, manager=SimpleNamespace(Queue=Queue), close=lambda: None
        ),
    )

    def create(*, managed=False, status=None, mock_delivery=True):
        if mock_delivery:
            monkeypatch.setattr(cloud_jobs, "_upload_request", complete_request)
        service = Service(
            bhe_uri="http://localhost:8000",
            token_key="test-key",
            token_id="test-id",
            collector_name="openhound-faker",
            cloud_collection=managed,
            status=status,
        )
        if status is not None:
            request.addfinalizer(service.worker.close)
        return service

    return create


@pytest.fixture
def mock_service(make_service):
    return make_service()


@pytest.fixture
def mock_managed_service(make_service):
    return make_service(managed=True)


@pytest.fixture
def managed_service(mock_managed_service, mock_bloodhound_api):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    state.collector_job_queue_response = load_json(
        "collector_jobs_available_with_job.json"
    )
    # Discovery is intentionally stale. Only the claimed snapshot is authoritative.
    state.collector_job_queue_response["data"]["jobs"][0]["secret_key_id"] = (
        "stale-reference"
    )
    claimed_at = datetime.now(UTC)
    state.collector_job_claim_response.update(
        secret_key_id="private-secret-reference",
        status="claimed",
        params=CLAIMED_PARAMS,
        claimed_by="33333333-3333-3333-3333-333333333333",
        claimed_at=claimed_at.isoformat(),
        claim_expires_at=(claimed_at + timedelta(minutes=15)).isoformat(),
    )
    service.handoffs = []
    service.secret_requests = []

    def get_secret_value(*, SecretId):
        state.managed_events.append("retrieve")
        service.secret_requests.append(SecretId)
        return {"SecretString": json.dumps(COLLECTOR_SECRETS)}

    service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=get_secret_value)
    )

    def start_handoff(prepared):
        state.managed_events.append("start_handoff")
        service.handoffs.append(prepared)

    service.jobs.cloud_job_runner = start_handoff
    return service


@pytest.fixture
def stateful_managed_service(managed_service, mock_bloodhound_api):
    state = mock_bloodhound_api.app.state
    state.collector_job_stateful_claims = True
    job_a = state.collector_job_queue_response["data"]["jobs"][0]
    job_b = {**job_a, "id": "22222222-2222-2222-2222-222222222222"}
    state.collector_job_queue_response["data"]["jobs"].append(job_b)
    state.collector_job_lost_claim_responses = (
        bloodhound_enterprise.MANAGED_JOB_CLAIM_MAX_ATTEMPTS
    )
    return managed_service

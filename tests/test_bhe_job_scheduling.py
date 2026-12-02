import base64
import gzip
import hashlib
import hmac
import json
import logging
import os
import signal
import subprocess
import sys
import time
import traceback
from concurrent.futures import Future, ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from threading import Event, Thread
from types import SimpleNamespace
from urllib.parse import urlsplit
from uuid import UUID

import boto3
import dlt
import pytest
import requests
from botocore.exceptions import ClientError
from botocore.stub import Stubber
from fastapi import FastAPI, Request, Response
from fastapi.testclient import TestClient

from openhound.core.clients import bloodhound, bloodhound_enterprise
from openhound.core.clients.aws_secrets_manager import (
    AWSSecretsManager,
    SecretPermissionError,
)
from openhound.core.clients.bhe_credentials import AWSBHECredentials, BHECredentials
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import (
    CloudCollectorJobOutcome,
    JobStatus,
)
from openhound.core.clients.models.jobs import (
    CollectorJob,
    CollectorJobsAvailable,
    ManagementOperation,
    ManagementOperationStatus,
    ManagementOperationType,
)
from openhound.core.models.graph import Graph
from openhound.scheduler import cloud_jobs, standard_jobs
from openhound.scheduler import service as scheduler_service
from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.cloud_jobs import (
    CloudJobProcessingError,
    CloudRuntimeUnavailableError,
)
from openhound.scheduler.configuration import CloudConfigurationError
from openhound.scheduler.service import Service
from openhound.scheduler.status import SchedulerStatus
from openhound.scheduler.worker import (
    ExtensionNotFoundError,
    Result,
    _subprocess_collect,
)

TEST_DATA_DIR = Path(__file__).parent / "test_data" / "api" / "jobs"
MANAGEMENT_DATA_DIR = Path(__file__).parent / "test_data" / "api" / "management"
CLAIMED_PARAMS = {"sources": {"source": {"sample": {"node_count": 4}}}}
COLLECTOR_SECRETS = {
    "sources": {
        "source": {"sample": {"credentials": {"token": "private-credential-value"}}}
    }
}


class PausedUploadClient(bloodhound.BloodHound):
    """Pause a real spawned upload after signing, but before its dispatch gate."""

    def request(self, *args, before_send, **kwargs):
        def signed():
            self.signing_finished.set()
            assert self.resume_dispatch.wait(10)
            before_send()

        return super().request(*args, before_send=signed, **kwargs)


def load_json(filename: str) -> dict:
    with open(TEST_DATA_DIR / filename, "r") as f:
        return json.load(f)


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

    @app.get("/api/v2/collie-job-queue/current")
    async def current_cloud_collector_job():
        if app.state.collector_job_active_id is None:
            return Response(status_code=404)
        return {"data": {"job": app.state.collector_job_claim_response}}

    @app.post("/api/v2/jobs/start")
    async def start_job(body: dict):
        app.state.job_started = True
        app.state.start_payload = body
        return load_json("job_start.json")

    @app.post("/api/v2/collie-job-queue/{job_id}/claim")
    async def claim_cloud_collector_job(job_id: str, request: Request):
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
    async def end_cloud_collector_job(job_id: str, body: dict):
        app.state.managed_events.append("end")
        app.state.collector_job_end_requests.append({"job_id": job_id, "body": body})
        status = (
            app.state.collector_job_end_statuses.pop(0)
            if app.state.collector_job_end_statuses
            else 200
        )
        if status == 200 and app.state.collector_job_active_id == job_id:
            app.state.collector_job_active_id = None
        return Response(
            "raw-provider-secret" if status != 200 else "", status_code=status
        )

    @app.post("/api/v2/collie-job-queue/{job_id}/start")
    async def start_cloud_collector_job(job_id: str, request: Request):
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
    async def heartbeat_cloud_collector_job(job_id: str, request: Request):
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
                "storage_key": "client-123--openhound-sample_support_bundle_2026-01-01_00-00-00.zip",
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
        body = kwargs.get("data")
        if body is not None and hasattr(body, "read"):
            kwargs["data"] = body.read()
        parsed_url = urlsplit(url)
        path = parsed_url.path
        if parsed_url.query:
            path = f"{path}?{parsed_url.query}"
        if method.upper() == "GET":
            return mock_bloodhound_api.get(path)
        if method.upper() == "POST":
            return mock_bloodhound_api.post(path, **kwargs)
        if method.upper() == "PUT":
            return mock_bloodhound_api.put(path, **kwargs)

        raise AssertionError(f"Unhandled method: {method}")

    @contextmanager
    def complete_request(send, body, *, before_dispatch):
        # Keep the signed request in-process so it reaches the FastAPI mock.
        send(body, before_send=before_dispatch)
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
            collector_name="openhound-sample",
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


def test_client_update_sends_metadata(mock_service, mock_bloodhound_api, monkeypatch):
    monkeypatch.setattr(
        bloodhound_enterprise.socket, "gethostname", lambda: "test-host"
    )
    monkeypatch.setattr(
        bloodhound_enterprise.socket,
        "gethostbyname",
        lambda hostname: "192.0.2.10",
    )

    mock_service.client.update_client_metadata()

    assert mock_bloodhound_api.app.state.client_update_payload == {
        "Address": "192.0.2.10",
        "Hostname": "test-host",
        "Version": "v0.3.0-rc1",
    }


@pytest.mark.parametrize("managed", [False, True])
def test_scheduler_start_routes_requests_by_mode(
    make_service, mock_bloodhound_api, monkeypatch, caplog, managed
):
    service = make_service(managed=managed)
    state = mock_bloodhound_api.app.state
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)

    def next_poll(seconds):
        assert seconds == service.interval
        service.exit = True
        if service.worker.future is not None:
            service.worker.future.set_result(Result({}, service.worker.job_running))

    if managed:
        monkeypatch.setattr(
            scheduler_service, "wait_for_shutdown", lambda delay, _: next_poll(delay)
        )
    else:
        monkeypatch.setattr(scheduler_service.time, "sleep", next_poll)

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        service.start()

    if managed:
        assert "Cloud Collection service started" in caplog.text
        assert state.client_update_payload is None
        assert state.management_available_requests == 0
        assert len(state.collector_job_queue_requests) == 1
        assert state.jobs_available_requests == state.jobs_current_requests == 0
    else:
        assert "Standard Collection service started" in caplog.text
        assert state.client_update_payload is not None
        assert state.management_available_requests == 1
        assert state.collector_job_queue_requests == []
        assert state.jobs_available_requests == 1


def test_request_forwards_connect_and_read_timeouts(monkeypatch):
    captured = {}

    class Response:
        status_code = 204
        text = ""

    def mock_request(**kwargs):
        captured.update(kwargs)
        return Response()

    monkeypatch.setattr(bloodhound.requests, "request", mock_request)
    client = bloodhound.BloodHound(token_key="test-key", token_id="test-id")

    client.request(method="POST", path="/test", timeout=(1.5, 3.5))

    assert captured["timeout"] == (1.5, 3.5)


def test_cloud_client_refreshes_credentials_and_retries_once_after_401(monkeypatch):
    responses = iter(
        [
            SimpleNamespace(status_code=401, text="expired"),
            SimpleNamespace(status_code=204, text=""),
        ]
    )
    requests = []

    def mock_request(**kwargs):
        requests.append(kwargs)
        return next(responses)

    refreshes = []

    def refresh():
        refreshes.append(True)
        return BHECredentials(token_id="new-id", token_key="new-key")

    monkeypatch.setattr(bloodhound.requests, "request", mock_request)
    client = bloodhound_enterprise.BloodHoundEnterprise(
        token_key="old-key",
        token_id="old-id",
        credential_refresh=refresh,
    )

    client.request(method="GET", path="/test", timeout=(10, 20))

    assert refreshes == [True]
    assert len(requests) == 2
    assert requests[0]["headers"]["Authorization"] == "bhesignature old-id"
    assert requests[1]["headers"]["Authorization"] == "bhesignature new-id"
    assert [request["timeout"] for request in requests] == [(10, 20), (10, 20)]
    assert client.token_id == "new-id"
    assert client.token_key == "new-key"


def test_cloud_client_does_not_retry_a_second_401(monkeypatch):
    def mock_request(**kwargs):
        return SimpleNamespace(status_code=401, text="still expired")

    refreshes = []

    def refresh():
        refreshes.append(True)
        return BHECredentials(token_id="new-id", token_key="new-key")

    monkeypatch.setattr(bloodhound.requests, "request", mock_request)
    client = bloodhound_enterprise.BloodHoundEnterprise(
        token_key="old-key",
        token_id="old-id",
        credential_refresh=refresh,
    )

    with pytest.raises(BloodHoundHTTPError) as error:
        client.request(method="GET", path="/test")

    assert error.value.code == 401
    assert refreshes == [True]


@pytest.mark.parametrize("endpoint", ["end", "ingest"])
@pytest.mark.parametrize("rotation", ["before-send", "after-401"])
def test_replay_compares_credentials_used_by_rejected_attempt(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path, endpoint, rotation
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    state.collector_job_heartbeat_statuses = [401, 200]
    if endpoint == "end":
        state.collector_job_end_statuses = [401, 200]
    else:
        state.managed_ingest_statuses = [401, 202]
    refreshes, authorizations = [], []
    send = requests.request

    def refresh():
        number = len(refreshes) + 1
        refreshes.append(number)
        return BHECredentials(f"key-{number}", f"id-{number}")

    def request(method, url, **kwargs):
        protected = url.endswith(f"/{endpoint}")
        if protected:
            authorizations.append(kwargs["headers"]["Authorization"])
        response = send(method, url, **kwargs)
        if protected and len(authorizations) == 1:
            clock.now = 300
        return response

    service.client._credential_refresh = refresh
    monkeypatch.setattr(requests, "request", request)
    clock.now = 300 if rotation == "before-send" else 299
    if endpoint == "end":
        service.jobs._end_job(job_id, None)
    else:
        path = tmp_path / "graph.json"
        path.write_text(Graph(graph={}).model_dump_json())
        result = Result({}, job_id, tmp_path, [path])
        assert service.jobs._deliver_result(job_id, result)
        assert result.uploaded_files == 1
        assert service.jobs._upload_failure is None

    assert authorizations == (
        ["bhesignature id-1", "bhesignature id-2"]
        if rotation == "before-send"
        else ["bhesignature test-id", "bhesignature id-1"]
    )
    assert len(refreshes) == (2 if rotation == "before-send" else 1)


def test_claim_cleanup_survives_executor_replacement_failure(
    mock_managed_service, monkeypatch
):
    service = mock_managed_service
    status = SchedulerStatus()
    service.jobs.status = status
    job_id = "collector-job-123"
    service.jobs.run_claimed_job(job_id, {}, {})

    def fail_replacement():
        raise OSError("executor unavailable")

    monkeypatch.setattr(service.worker, "_create_executor", fail_replacement)
    with pytest.raises(OSError, match="executor unavailable"):
        service.jobs._abort_cloud_job(job_id)

    assert service.worker.job_running is None
    assert status.snapshot()["occupied_slots"] == 0
    assert service.jobs.next_heartbeat_at is None
    assert not service.jobs._claim_lost


def test_upload_artifact_part_uses_bounded_timeouts(mock_service, monkeypatch):
    captured = {}

    def capture_request(*args, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(mock_service.client, "request", capture_request)

    mock_service.client.upload_artifact_part("artifact-123", 1, b"part")

    assert captured["timeout"] == (
        bloodhound_enterprise.SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
        bloodhound_enterprise.SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
    )


def test_available_collector_jobs_uses_bounded_timeouts(mock_service, monkeypatch):
    captured = {}

    def capture_request(*args, **kwargs):
        captured.update(kwargs)
        return SimpleNamespace(
            json=lambda: load_json("collector_jobs_available_empty.json")
        )

    monkeypatch.setattr(mock_service.client, "request", capture_request)

    mock_service.client.available_cloud_collector_jobs("openhound-sample")

    assert captured["timeout"] == (
        bloodhound_enterprise.CLOUD_JOB_AVAILABLE_CONNECT_TIMEOUT_SECONDS,
        bloodhound_enterprise.CLOUD_JOB_AVAILABLE_READ_TIMEOUT_SECONDS,
    )


@pytest.mark.parametrize("status", ["claimed", "running"])
def test_discovery_waits_for_an_existing_claim_to_clear(
    mock_managed_service, mock_bloodhound_api, monkeypatch, caplog, status
):
    state = mock_bloodhound_api.app.state
    claim = state.collector_job_claim_response
    job_id = claim["id"]
    claim.update(status=status, claim_expires_at="2001-01-01T00:00:00Z")
    state.collector_job_active_id = job_id
    calls = []
    send = requests.request

    def record(method, url, **kwargs):
        calls.append((method, urlsplit(url).path.rsplit("/", 1)[-1]))
        return send(method, url, **kwargs)

    monkeypatch.setattr(requests, "request", record)
    mock_managed_service._poll()
    assert calls == [("GET", "current")]
    assert f"DELETE /api/v2/collie-job-queue/{job_id}" in caplog.text
    state.collector_job_active_id = None
    calls.clear()
    mock_managed_service._poll()
    assert calls == [("GET", "current"), ("GET", "available")]


@pytest.mark.parametrize(
    "response",
    [
        SimpleNamespace(status_code=503, text=""),
        SimpleNamespace(status_code=200, json=lambda: {"data": {}}),
    ],
    ids=["unavailable", "malformed"],
)
def test_failed_current_lookup_is_retried_before_discovery(
    mock_managed_service, monkeypatch, response
):
    calls = []

    def request(method, url, **kwargs):
        calls.append((method, urlsplit(url).path))
        return response

    monkeypatch.setattr(requests, "request", request)
    mock_managed_service._poll()
    mock_managed_service._poll()
    assert calls == [("GET", "/api/v2/collie-job-queue/current")] * 2


def test_client_update_uses_unknown_when_hostname_lookup_fails(
        mock_service, mock_bloodhound_api, monkeypatch
):
    def raise_error():
        raise OSError("hostname unavailable")

    monkeypatch.setattr(bloodhound_enterprise.socket, "gethostname", raise_error)

    mock_service.client.update_client_metadata()

    assert mock_bloodhound_api.app.state.client_update_payload == {
        "Address": "unknown",
        "Hostname": "unknown",
        "Version": "v0.3.0-rc1",
    }


def test_client_update_uses_unknown_when_ip_lookup_fails(
        mock_service, mock_bloodhound_api, monkeypatch
):
    monkeypatch.setattr(
        bloodhound_enterprise.socket, "gethostname", lambda: "test-host"
    )

    def raise_error(hostname: str):
        raise OSError(f"{hostname} unavailable")

    monkeypatch.setattr(bloodhound_enterprise.socket, "gethostbyname", raise_error)

    mock_service.client.update_client_metadata()

    assert mock_bloodhound_api.app.state.client_update_payload == {
        "Address": "unknown",
        "Hostname": "test-host",
        "Version": "v0.3.0-rc1",
    }


@pytest.mark.parametrize(
    ("outcome", "failure_message", "metadata", "expected_body"),
    [
        (
            CloudCollectorJobOutcome.SUCCEEDED,
            None,
            None,
            {"outcome": "succeeded"},
        ),
        (
            CloudCollectorJobOutcome.FAILED,
            "Collection failed",
            {"phase": "collect"},
            {
                "outcome": "failed",
                "failure_message": "Collection failed",
                "metadata": {"phase": "collect"},
            },
        ),
    ],
)
def test_end_cloud_job_sends_cloud_outcome(
    mock_service,
    mock_bloodhound_api,
    outcome,
    failure_message,
    metadata,
    expected_body,
):
    mock_service.client.end_cloud_collector_job(
        "collector-job-123",
        outcome,
        failure_message=failure_message,
        metadata=metadata,
    )

    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": "collector-job-123", "body": expected_body}
    ]


def test_start_and_heartbeat_collector_job_use_bodyless_requests(
    mock_service, mock_bloodhound_api
):
    job_id = "e0d43dbd-2cdf-4d68-9a81-2f95cd58a92f"
    mock_service.client.start_cloud_collector_job(job_id)
    mock_service.client.heartbeat_cloud_collector_job(job_id)

    assert mock_bloodhound_api.app.state.collector_job_start_requests == [(job_id, b"")]
    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == [
        (job_id, b"")
    ]


def test_start_and_heartbeat_collector_job_use_bounded_timeouts(
    mock_service, monkeypatch
):
    requests_sent = []
    monkeypatch.setattr(
        mock_service.client,
        "request",
        lambda *args, **kwargs: requests_sent.append(kwargs),
    )

    mock_service.client.start_cloud_collector_job("collector-job-123")
    mock_service.client.heartbeat_cloud_collector_job("collector-job-123")

    assert [request["timeout"] for request in requests_sent] == [
        (
            bloodhound_enterprise.CLOUD_JOB_LIFECYCLE_CONNECT_TIMEOUT_SECONDS,
            bloodhound_enterprise.CLOUD_JOB_LIFECYCLE_READ_TIMEOUT_SECONDS,
        )
    ] * 2


def test_end_cloud_job_uses_bounded_timeouts(mock_service, monkeypatch):
    captured = {}

    def capture_request(*args, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(mock_service.client, "request", capture_request)

    mock_service.client.end_cloud_collector_job(
        "collector-job-123", CloudCollectorJobOutcome.SUCCEEDED
    )

    assert captured["timeout"] == (
        bloodhound_enterprise.CLOUD_JOB_END_CONNECT_TIMEOUT_SECONDS,
        bloodhound_enterprise.CLOUD_JOB_END_READ_TIMEOUT_SECONDS,
    )


@pytest.mark.parametrize(
    "transient_error",
    [
        BloodHoundHTTPError("server error", 500),
        requests.ConnectionError("connection failed"),
        requests.Timeout("request timed out"),
    ],
    ids=["http-500", "connection-error", "timeout"],
)
def test_end_cloud_job_retries_transient_errors(
    mock_service, monkeypatch, caplog, transient_error
):
    attempts = 0
    delays = []

    def flaky_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise transient_error
        return object()

    monkeypatch.setattr(mock_service.client, "request", flaky_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with caplog.at_level(
        logging.DEBUG, logger="openhound.core.clients.bloodhound_enterprise"
    ):
        mock_service.client.end_cloud_collector_job(
            "collector-job-123", CloudCollectorJobOutcome.SUCCEEDED
        )

    assert attempts == 2
    assert delays == [bloodhound_enterprise.CLOUD_JOB_END_RETRY_DELAY_SECONDS]
    assert [
        record.levelno
        for record in caplog.records
        if record.getMessage().startswith(
            (
                "Attempting to end Cloud Collection job",
                "Cloud Collection job collector-job-123 end attempt failed",
                "Cloud Collection job collector-job-123 ended successfully",
            )
        )
    ] == [logging.INFO, logging.INFO, logging.INFO, logging.INFO]
    assert any(
        record.levelno == logging.DEBUG
        and getattr(record, "endpoint", None)
        == "/api/v2/collie-job-queue/collector-job-123/end"
        for record in caplog.records
    )


def test_end_cloud_job_raises_after_transient_retries_are_exhausted(
    mock_service, monkeypatch
):
    attempts = 0
    delays = []

    def unavailable(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise BloodHoundHTTPError("temporarily unavailable", 503)

    monkeypatch.setattr(mock_service.client, "request", unavailable)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with pytest.raises(BloodHoundHTTPError) as error:
        mock_service.client.end_cloud_collector_job(
            "collector-job-123", CloudCollectorJobOutcome.FAILED
        )

    assert error.value.code == 503
    assert attempts == 4
    assert delays == [bloodhound_enterprise.CLOUD_JOB_END_RETRY_DELAY_SECONDS] * (
        bloodhound_enterprise.CLOUD_JOB_END_MAX_ATTEMPTS - 1
    )


def test_end_cloud_job_does_not_retry_non_transient_client_error(
    mock_service, monkeypatch
):
    attempts = 0
    delays = []

    def bad_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise BloodHoundHTTPError("bad request", 400)

    monkeypatch.setattr(mock_service.client, "request", bad_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with pytest.raises(BloodHoundHTTPError) as error:
        mock_service.client.end_cloud_collector_job(
            "collector-job-123", CloudCollectorJobOutcome.FAILED
        )

    assert error.value.code == 400
    assert attempts == 1
    assert delays == []


@pytest.mark.parametrize(
    "request_error",
    [
        requests.exceptions.InvalidURL("invalid URL"),
        requests.exceptions.TooManyRedirects("too many redirects"),
    ],
    ids=["invalid-url", "too-many-redirects"],
)
def test_end_cloud_job_does_not_retry_non_transient_request_error(
    mock_service, monkeypatch, request_error
):
    attempts = 0
    delays = []

    def invalid_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise request_error

    monkeypatch.setattr(mock_service.client, "request", invalid_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with pytest.raises(type(request_error)):
        mock_service.client.end_cloud_collector_job(
            "collector-job-123", CloudCollectorJobOutcome.FAILED
        )

    assert attempts == 1
    assert delays == []


def test_jobs_starts_new_job(mock_service, mock_bloodhound_api):
    """Runs _check_jobs and checks if the new job is started when available."""

    job = mock_service.jobs.check_jobs()
    assert job is not None
    assert job.id == 123
    assert isinstance(job.id, int)
    assert mock_bloodhound_api.app.state.job_started is False


def test_jobs_no_jobs_available(mock_service, mock_bloodhound_api):
    """Test that _check_jobs returns no jobs available."""

    mock_bloodhound_api.app.state.job_started = True
    assert mock_service.jobs.check_jobs() is None


def test_cloud_collector_job_check_requests_first_queue_job(
    mock_managed_service, mock_bloodhound_api
):
    mock_bloodhound_api.app.state.collector_job_queue_response = load_json(
        "collector_jobs_available_with_job.json"
    )

    job = mock_managed_service.jobs.check_cloud_collector_jobs()

    assert job is not None
    assert job.id == UUID("11111111-1111-1111-1111-111111111111")
    assert mock_bloodhound_api.app.state.collector_job_queue_requests == [
        {
            "limit": "1",
            "job_key": "eq:openhound-sample",
            "sort_by": ["-priority", "created_at"],
        }
    ]
    assert mock_bloodhound_api.app.state.jobs_available_requests == 0


def test_collector_job_queue_response_parses_contract_fields(
    mock_service, mock_bloodhound_api
):
    payload = load_json("collector_jobs_available_with_jobs.json")
    mock_bloodhound_api.app.state.collector_job_queue_response = payload

    response = mock_service.client.available_cloud_collector_jobs("openhound-sample")
    job = response.data.jobs[0]

    assert response.count == 2
    assert response.skip == 0
    assert response.limit == 2
    assert job == CollectorJob.model_validate(payload["data"]["jobs"][0])
    assert job.id == UUID("11111111-1111-1111-1111-111111111111")
    assert job.job_schedule_id is None
    assert job.job_profile_id is None
    assert job.job_type_id == 7
    assert isinstance(job.job_type_id, int)
    assert job.job_key == "openhound-sample"
    assert job.version == "v2"
    assert job.params == {
        "sources": {
            "source": {
                "sample": {
                    "domains": ["example.com", "example.org"],
                    "include_deleted": False,
                    "nested": {"depth": 2},
                }
            }
        }
    }
    assert job.scope_client_id is None
    assert job.external_secret_key_id is None
    assert job.secret_key_id is None
    assert job.priority == 10
    assert job.status == "ready"
    assert job.run_at.isoformat() == "2026-02-20T10:00:00+00:00"
    assert job.unclaimed_deadline_at.isoformat() == "2026-02-20T10:05:00+00:00"
    assert job.attempts == 0
    assert job.max_attempts == 3
    assert job.last_failure is None
    assert job.claimed_by is None
    assert job.claimed_at is None
    assert job.claim_expires_at is None
    assert job.created_at.isoformat() == "2026-02-20T09:00:00+00:00"
    assert job.updated_at.isoformat() == "2026-02-20T09:30:00+00:00"

    associated_job = response.data.jobs[1]
    assert associated_job.external_secret_key_id == "external-key"
    assert associated_job.id == UUID("22222222-2222-2222-2222-222222222222")
    assert associated_job.job_schedule_id == UUID(
        "44444444-4444-4444-4444-444444444444"
    )
    assert associated_job.job_profile_id == UUID("55555555-5555-5555-5555-555555555555")
    assert associated_job.job_type_id == 8
    assert isinstance(associated_job.job_type_id, int)


@pytest.mark.parametrize(
    "field",
    ["id", "job_schedule_id", "job_profile_id", "scope_client_id", "claimed_by"],
)
def test_collector_job_queue_response_rejects_invalid_uuids(field):
    payload = load_json("collector_jobs_available_with_jobs.json")

    payload["data"]["jobs"][1][field] = "not-a-uuid"

    with pytest.raises(ValueError):
        CollectorJobsAvailable.model_validate(payload)


@pytest.mark.parametrize(
    "field", ["job_schedule_id", "job_profile_id", "scope_client_id", "claimed_by"]
)
def test_collector_job_queue_response_requires_nullable_uuid_fields(field):
    payload = load_json("collector_jobs_available_with_jobs.json")

    del payload["data"]["jobs"][0][field]

    with pytest.raises(ValueError):
        CollectorJobsAvailable.model_validate(payload)


@pytest.mark.parametrize("operation", ["available", "claim"])
@pytest.mark.parametrize("field", ["job_schedule_id", "job_profile_id"])
@pytest.mark.parametrize(
    "value", ["not-a-uuid", 42, "42"], ids=["malformed", "integer", "numeric-string"]
)
def test_cloud_queue_clients_reject_invalid_associations(
    mock_service, mock_bloodhound_api, operation, field, value
):
    state = mock_bloodhound_api.app.state
    payload = load_json("collector_jobs_available_with_job.json")
    job = payload["data"]["jobs"][0]
    job[field] = value
    state.collector_job_queue_response = payload
    state.collector_job_claim_response = job

    if operation == "available":
        with pytest.raises(
            RuntimeError, match="^Invalid Cloud Collection queue response$"
        ):
            mock_service.client.available_cloud_collector_jobs("openhound-sample")
        assert len(state.collector_job_queue_requests) == 1
    else:
        with pytest.raises(
            RuntimeError, match="^Invalid Cloud Collection claim response$"
        ):
            mock_service.client.claim_cloud_collector_job(job["id"])
        assert len(state.collector_job_claim_requests) == 1


def test_cloud_collector_job_check_returns_no_job_for_empty_queue(
    mock_managed_service, mock_bloodhound_api
):
    assert mock_managed_service.jobs.check_cloud_collector_jobs() is None
    assert len(mock_bloodhound_api.app.state.collector_job_queue_requests) == 1


def test_queue_http_error_is_logged_and_re_raised(
    mock_managed_service, mock_bloodhound_api, caplog
):
    mock_bloodhound_api.app.state.collector_job_queue_error_status = 503

    with caplog.at_level(logging.ERROR), pytest.raises(BloodHoundHTTPError):
        mock_managed_service.jobs.check_cloud_collector_jobs()

    queue_errors = [
        record
        for record in caplog.records
        if record.name == "openhound.core.clients.bloodhound_enterprise"
        and record.levelno == logging.ERROR
        and record.getMessage() == "Cloud Collection job queue request failed."
    ]
    assert len(queue_errors) == 1


def test_poll_starts_new_job(mock_service, mock_bloodhound_api, monkeypatch):
    """Similar to test_jobs_starts_new_job but using the poll method"""
    submitted = Future()

    def unexpected_secret(*args, **kwargs):
        pytest.fail("Standard jobs must not retrieve job credentials")

    monkeypatch.setattr(AWSSecretsManager, "get_secret", unexpected_secret)
    submitted_args = []

    def submit(*args):
        submitted_args.append(args)
        return submitted

    monkeypatch.setattr(mock_service.worker.executor, "submit", submit)

    mock_service._poll()

    assert mock_service.worker.job_running == 123
    assert isinstance(mock_service.worker.job_running, int)
    assert mock_service.worker.future is submitted
    assert submitted_args[0][1:] == ("openhound-sample", 123, None, None)
    assert isinstance(submitted_args[0][2], int)
    assert mock_bloodhound_api.app.state.job_started is True
    assert mock_bloodhound_api.app.state.start_payload == {"id": 123}
    assert mock_bloodhound_api.app.state.collector_job_queue_requests == []
    assert mock_bloodhound_api.app.state.collector_job_claim_requests == []
    assert mock_bloodhound_api.app.state.collector_job_end_requests == []


def test_job_already_running(mock_service, monkeypatch):
    """Test that a new process is not started if a job is already running."""

    mock_service.worker.job_running = 420
    mock_service.worker.future = Future()

    def fail_submit(*args, **kwargs):
        raise AssertionError("submit should not be called")

    monkeypatch.setattr(mock_service.worker.executor, "submit", fail_submit)

    mock_service._poll()

    assert mock_service.worker.job_running == 420


def test_poll_handles_completed_job(mock_service, mock_bloodhound_api):
    """Run the _poll method and check if the job completed succesfully."""
    mock_bloodhound_api.app.state.job_started = True
    future = Future()
    future.set_result(Result(results={"collect": ["a"]}, job_id=123))
    mock_service.worker.future = future
    mock_service.worker.job_running = 123

    mock_service._poll()

    assert mock_service.worker.future is None
    assert mock_service.worker.job_running is None
    assert mock_bloodhound_api.app.state.job_ended is True
    assert mock_bloodhound_api.app.state.end_payload == {
        "status": JobStatus.COMPLETE.value,
        "message": "Collector 'openhound-sample' completed successfully",
    }


def test_poll_missing_extension(mock_service, mock_bloodhound_api):
    """Run the _poll method and check if the job fails by raising an ExtensionNotFoundError"""
    mock_bloodhound_api.app.state.job_started = True
    future = Future()
    future.set_exception(ExtensionNotFoundError("missing"))
    mock_service.worker.future = future
    mock_service.worker.job_running = 123

    mock_service._poll()

    assert mock_service.worker.future is None
    assert mock_service.worker.job_running is None
    assert mock_bloodhound_api.app.state.job_ended is True
    assert mock_bloodhound_api.app.state.end_payload == {
        "status": JobStatus.FAILED.value,
        "message": "Collector 'openhound-sample' not found",
    }


def test_poll_recovers_from_broken_process_pool(mock_service, mock_bloodhound_api):
    """A BrokenProcessPool surfaced via future.result() should fail the job, clear state, and rebuild the executor."""
    mock_bloodhound_api.app.state.job_started = True
    future = Future()
    future.set_exception(BrokenProcessPool("worker died"))
    mock_service.worker.future = future
    mock_service.worker.job_running = 123
    original_executor = mock_service.worker.executor

    mock_service._poll()

    assert mock_service.worker.future is None
    assert mock_service.worker.job_running is None
    assert mock_service.worker.executor is not original_executor
    assert mock_bloodhound_api.app.state.job_ended is True
    assert mock_bloodhound_api.app.state.end_payload == {
        "status": JobStatus.FAILED.value,
        "message": "Collection worker for 'openhound-sample' was terminated abruptly",
    }


def test_start_job_recovers_when_submit_raises_broken_pool(
        mock_service, mock_bloodhound_api, monkeypatch
):
    """If executor.submit raises BrokenProcessPool after the BHE job was started, the job should be ended FAILED, state cleared, and the executor rebuilt."""

    def broken_submit(*args, **kwargs):
        raise BrokenProcessPool("worker died before submit")

    monkeypatch.setattr(mock_service.worker.executor, "submit", broken_submit)
    original_executor = mock_service.worker.executor

    mock_service._poll()

    assert mock_service.worker.future is None
    assert mock_service.worker.job_running is None
    assert mock_service.worker.executor is not original_executor
    assert mock_bloodhound_api.app.state.job_started is True
    assert mock_bloodhound_api.app.state.job_ended is True
    assert mock_bloodhound_api.app.state.end_payload == {
        "status": JobStatus.FAILED.value,
        "message": "Failed to start collector 'openhound-sample': worker pool was broken",
    }


def test_checkin_calls_jobs_current_when_job_running(mock_service, monkeypatch):
    """_poll() should call jobs_current via the else-branch check-in when a job is running."""
    # Simulate a job in progress with no completed future — skips the completion handler,
    # reaches the else-branch, and triggers jobs_current as a check-in heartbeat.
    mock_service.worker.job_running = 123
    called = []

    def fake_jobs_current(self):
        called.append(True)

    monkeypatch.setattr(
        mock_service.client.__class__, "jobs_current", property(fake_jobs_current)
    )

    mock_service._poll()

    assert len(called) == 1


def test_checkin_noop_when_no_job_running(mock_service, monkeypatch):
    """_poll() should not call jobs_current via the else-branch check-in when no job is running."""
    # When idle (job_running is None), _poll() takes the if-branch and calls check_jobs()
    # instead of the else-branch check-in. jobs_current should never be touched.
    assert mock_service.worker.job_running is None
    called = []

    def fake_jobs_current(self):
        called.append(True)

    monkeypatch.setattr(
        mock_service.client.__class__, "jobs_current", property(fake_jobs_current)
    )
    # Stub check_jobs so _poll doesn't try to start a job; we only care the else-branch doesn't fire
    monkeypatch.setattr(mock_service.jobs, "check_jobs", lambda: None)

    mock_service._poll()

    assert len(called) == 0


def test_checkin_swallows_exception(mock_service, monkeypatch):
    """_poll() should swallow exceptions raised by jobs_current in the check-in else-branch."""
    # A transient BHE error during check-in must not crash the service loop.
    mock_service.worker.job_running = 123

    def raise_error(self):
        raise RuntimeError("BHE unreachable")

    monkeypatch.setattr(
        mock_service.client.__class__, "jobs_current", property(raise_error)
    )

    # Should not raise — _poll's except block absorbs the error
    mock_service._poll()


def test_scheduler_ingest_opengraph(
    mock_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    """Run the DLT pipeline with the openhound-sample collector + check the amount of ingested nodes + edges"""
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / ".dlt"))
    monkeypatch.setattr(
        scheduler_worker.dataflow,
        "Path",
        lambda value: tmp_path if value == "/tmp/openhound" else Path(value),
    )
    monkeypatch.setenv(
        "DESTINATION__BLOODHOUNDENTERPRISE__URL", "http://localhost:8000"
    )
    monkeypatch.setenv("DESTINATION__BLOODHOUNDENTERPRISE__TOKEN_KEY", "test-key")
    monkeypatch.setenv("DESTINATION__BLOODHOUNDENTERPRISE__TOKEN_ID", "test-id")
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__NODE_COUNT", "3")
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__SOFTWARE_PER_COMPUTER", "2")

    result = _subprocess_collect("sample", 123)

    assert result.job_id == 123
    assert mock_bloodhound_api.app.state.ingested_nodes == 13
    assert mock_bloodhound_api.app.state.ingested_edges == 15
    assert all(
        "traversable" not in properties
        for properties in mock_bloodhound_api.app.state.ingested_edge_properties
    )
    assert result.output_path is None
    assert result.data_files == []

    future = Future()
    future.set_result(result)
    mock_service.worker.job_running = 123
    mock_service.worker.future = future
    mock_service._shutdown()

    assert mock_bloodhound_api.app.state.job_ended is True
    assert mock_bloodhound_api.app.state.managed_ingest_requests == []
    assert mock_bloodhound_api.app.state.collector_job_end_requests == []


def _support_bundle_operation() -> dict:
    return json.loads(
        (MANAGEMENT_DATA_DIR / "management_available_with_operation.json").read_text()
    )["data"][0]


def test_check_management_returns_support_bundle_operation(
        mock_service, mock_bloodhound_api
):
    mock_bloodhound_api.app.state.management_operations = [_support_bundle_operation()]

    operation = mock_service.jobs.check_management()

    assert operation is not None
    assert operation.type is ManagementOperationType.SUPPORT_BUNDLE


def test_check_management_ignores_non_queued_operations(
        mock_service, mock_bloodhound_api
):
    operation = _support_bundle_operation()
    operation["status"] = ManagementOperationStatus.RUNNING.value
    mock_bloodhound_api.app.state.management_operations = [operation]

    assert mock_service.jobs.check_management() is None


def test_poll_prioritizes_management_over_a_new_job(
        mock_service, mock_bloodhound_api, monkeypatch
):
    mock_bloodhound_api.app.state.management_operations = [_support_bundle_operation()]
    sent = []
    monkeypatch.setattr(mock_service.jobs, "_send_support_bundle", sent.append)

    mock_service._poll()

    assert len(sent) == 1
    assert mock_bloodhound_api.app.state.job_started is False
    assert mock_bloodhound_api.app.state.collector_job_queue_requests == []


def test_poll_starts_job_when_no_management_work(
        mock_service, mock_bloodhound_api, monkeypatch
):
    submitted = Future()
    monkeypatch.setattr(mock_service.worker.executor, "submit", lambda *args: submitted)

    mock_service._poll()

    assert mock_bloodhound_api.app.state.job_started is True


@pytest.mark.parametrize("managed", [False, True])
def test_poll_still_checks_jobs_when_management_endpoint_fails(
    mock_service, managed_service, mock_bloodhound_api, monkeypatch, caplog, managed
):
    service = managed_service if managed else mock_service

    def fail_management(client):
        raise BloodHoundHTTPError("management unavailable", 503)

    monkeypatch.setattr(
        type(service.client), "management_available", property(fail_management)
    )
    with caplog.at_level(logging.ERROR):
        service._poll()

    state = mock_bloodhound_api.app.state
    if managed:
        assert state.managed_events == ["claim", "retrieve", "start_handoff"]
    else:
        assert state.job_started is True
    assert ("management unavailable" in caplog.text) is (not managed)
    assert any(record.exc_info is not None for record in caplog.records) is (
        not managed
    )


def test_poll_does_not_start_a_job_when_management_work_fails(
        mock_service, mock_bloodhound_api, monkeypatch
):
    mock_bloodhound_api.app.state.management_operations = [_support_bundle_operation()]

    def fail(operation):
        raise RuntimeError("upload failed")

    monkeypatch.setattr(mock_service.jobs, "_send_support_bundle", fail)

    mock_service._poll()

    assert mock_bloodhound_api.app.state.job_started is False
    assert mock_bloodhound_api.app.state.collector_job_queue_requests == []


def test_send_support_bundle_claims_uploads_completes_and_cleans_up(
        mock_service, mock_bloodhound_api, tmp_path, monkeypatch
):
    log = tmp_path / "openhound.log"
    log.write_text("support log")
    mock_service.jobs.log_base_path = tmp_path
    created = []
    original_create = standard_jobs.create_support_bundle

    def capture_bundle(*args):
        bundle = original_create(*args)
        created.append(bundle)
        return bundle

    monkeypatch.setattr(standard_jobs, "create_support_bundle", capture_bundle)
    operation = ManagementOperation.model_validate(_support_bundle_operation())

    mock_service.jobs._send_support_bundle(operation)

    assert mock_bloodhound_api.app.state.operation_start_payload == {
        "operation_id": operation.id
    }
    assert (
            mock_bloodhound_api.app.state.artifact_create_payload["operation_id"]
            == operation.id
    )
    assert mock_bloodhound_api.app.state.uploaded_parts
    assert mock_bloodhound_api.app.state.artifact_completed is True
    assert mock_bloodhound_api.app.state.operation_completed_by_artifact_upload is True
    assert mock_bloodhound_api.app.state.operation_end_payload == {
        "operation_id": operation.id,
        "status": ManagementOperationStatus.SUCCEEDED.value,
    }
    assert created and not created[0].exists()
    assert not created[0].parent.exists()


def test_create_artifact_upload_preserves_entire_create_response(
        mock_service, tmp_path
):
    bundle = tmp_path / "support-bundle.zip"
    bundle.write_bytes(b"support bundle")

    session = mock_service.client.create_artifact_upload("operation-123", bundle)

    assert session.artifact_id == "artifact-123"
    assert session.client_id == "client-123"
    assert session.storage_key.endswith("support_bundle_2026-01-01_00-00-00.zip")
    assert session.status == "pending"
    assert session.missing_parts == [1]
    assert session.management_operation.id == "operation-123"
    assert session.management_operation.artifact_id == session.artifact_id


@pytest.mark.parametrize(
    "failure_point",
    [
        "start_operation",
        "create_support_bundle",
        "create_artifact_upload",
        "upload_artifact_part",
        "complete_artifact_upload",
    ],
)
def test_send_support_bundle_marks_operation_failed_for_each_lifecycle_failure(
        mock_service, mock_bloodhound_api, monkeypatch, caplog, failure_point
):
    operation = ManagementOperation.model_validate(_support_bundle_operation())

    def fail(*args, **kwargs):
        raise RuntimeError(f"{failure_point} failed")

    if failure_point == "create_support_bundle":
        monkeypatch.setattr(standard_jobs, "create_support_bundle", fail)
    else:
        monkeypatch.setattr(mock_service.client, failure_point, fail)

    with pytest.raises(RuntimeError, match=f"{failure_point} failed"):
        mock_service.jobs._send_support_bundle(operation)

    assert mock_bloodhound_api.app.state.operation_end_payload == {
        "operation_id": operation.id,
        "status": ManagementOperationStatus.FAILED.value,
    }
    assert "Support bundle operation" in caplog.text
    assert f"{failure_point} failed" in caplog.text
    assert any(record.exc_info is not None for record in caplog.records)


def test_send_support_bundle_retries_transient_part_upload_failure(
    mock_service, monkeypatch, tmp_path, caplog
):
    log = tmp_path / "openhound.log"
    log.write_text("support log")
    mock_service.jobs.log_base_path = tmp_path
    operation = ManagementOperation.model_validate(_support_bundle_operation())
    original_request = mock_service.client.request
    attempts = 0
    delays = []

    def flaky_request(method, path, **kwargs):
        nonlocal attempts
        if "/parts/" in path:
            attempts += 1
            if attempts < 3:
                raise BloodHoundHTTPError("temporary upload failure", 503)
        return original_request(method, path, **kwargs)

    monkeypatch.setattr(mock_service.client, "request", flaky_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    mock_service.jobs._send_support_bundle(operation)

    assert attempts == 3
    assert delays == [2, 2]
    assert "temporary upload failure" in caplog.text
    assert any(
        record.levelno == logging.WARNING and record.exc_info is not None
        for record in caplog.records
    )


def test_support_bundle_retry_preserves_broad_request_exception_policy(
    mock_service, monkeypatch
):
    attempts = 0
    delays = []

    def request():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise requests.exceptions.InvalidURL("invalid URL")
        return "ok"

    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    result = mock_service.client._retry_support_bundle_request(
        "test support bundle request", request
    )

    assert result == "ok"
    assert attempts == 2
    assert delays == [bloodhound_enterprise.SUPPORT_BUNDLE_RETRY_DELAY_SECONDS]


def test_send_support_bundle_fails_after_transient_retries_are_exhausted(
    mock_service, mock_bloodhound_api, monkeypatch, tmp_path, caplog
):
    log = tmp_path / "openhound.log"
    log.write_text("support log")
    mock_service.jobs.log_base_path = tmp_path
    operation = ManagementOperation.model_validate(_support_bundle_operation())
    original_request = mock_service.client.request
    attempts = 0
    delays = []

    def unavailable_part_upload(method, path, **kwargs):
        nonlocal attempts
        if "/parts/" in path:
            attempts += 1
            raise BloodHoundHTTPError("temporarily unavailable", 503)
        return original_request(method, path, **kwargs)

    monkeypatch.setattr(mock_service.client, "request", unavailable_part_upload)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with pytest.raises(BloodHoundHTTPError):
        mock_service.jobs._send_support_bundle(operation)

    assert attempts == 4
    assert delays == [2, 2, 2]
    assert mock_bloodhound_api.app.state.operation_end_payload == {
        "operation_id": operation.id,
        "status": ManagementOperationStatus.FAILED.value,
    }
    assert "temporarily unavailable" in caplog.text
    assert any(record.exc_info is not None for record in caplog.records)


def test_collection_logs_include_extension_and_openhound_versions(monkeypatch, caplog):
    collector = SimpleNamespace(
        name="example",
        package_version="2.3.4",
        metadata=SimpleNamespace(version="1.2.3"),
    )
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )
    monkeypatch.setattr(
        scheduler_worker.dataflow, "pipeline", lambda extension: {"collect": []}
    )
    monkeypatch.setattr(scheduler_worker.openhound, "__version__", "4.5.6")

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        _subprocess_collect("example", 42)

    collection_records = [
        record
        for record in caplog.records
        if record.getMessage().startswith(
            ("Subprocess running collection", "Collection for job")
        )
    ]
    assert len(collection_records) == 2
    for record in collection_records:
        assert record.collector_extension == "example"
        assert record.collector_extension_version == "2.3.4"
        assert record.openhound_version == "4.5.6"
        assert record.job_id == 42


@pytest.mark.parametrize("collection_error", [None, RuntimeError("collection failed")])
@pytest.mark.parametrize(
    "report_error",
    [BloodHoundHTTPError("unauthorized", 401), RuntimeError("refresh failed")],
)
def test_completed_job_retries_reporting_without_losing_outcome(
    mock_service, monkeypatch, collection_error, report_error
):
    future = Future()
    if collection_error is None:
        future.set_result(Result(results={"collect": ["a"]}, job_id=123))
        expected = JobStatus.COMPLETE
    else:
        future.set_exception(collection_error)
        expected = JobStatus.FAILED
    mock_service.worker.future = future
    mock_service.worker.job_running = 123
    reports = []

    def end_job(status, message):
        reports.append((status, message))
        if len(reports) == 1:
            raise report_error

    monkeypatch.setattr(mock_service.client, "end_job", end_job)
    monkeypatch.setattr(mock_service.jobs, "check_jobs", lambda: None)

    mock_service._poll()

    assert mock_service.worker.future is future
    assert mock_service.worker.job_running == 123
    assert [status for status, _ in reports] == [expected]

    mock_service._poll()

    assert mock_service.worker.future is None
    assert mock_service.worker.job_running is None
    assert reports == [reports[0], reports[0]]


def test_cloud_refresh_rejects_invalid_id_and_recovers(mock_service, monkeypatch):
    from openhound.core.clients.bhe_credentials import (
        AWSBHECredentials,
        InvalidBHECredentialsSecret,
    )

    secret = {"token_id": "invalid-id", "token_key": "new-key"}
    provider = AWSBHECredentials("bhe", SimpleNamespace(get_secret=lambda _: secret))
    client = mock_service.client
    client._credential_refresh = provider.refresh
    old_pair = (client.token_id, client.token_key)
    attempts = []
    valid_id = "12345678-1234-1234-1234-123456789abc"

    def request(self, **kwargs):
        attempts.append((self.token_id, self.token_key))
        if self.token_id != valid_id:
            raise BloodHoundHTTPError("unauthorized", 401)
        return "ok"

    monkeypatch.setattr(bloodhound.BloodHound, "request", request)

    with pytest.raises(InvalidBHECredentialsSecret):
        client.request("GET", "/test")

    assert (client.token_id, client.token_key) == old_pair
    assert attempts == [old_pair]

    secret["token_id"] = valid_id
    assert client.request("GET", "/test") == "ok"
    assert attempts == [old_pair, old_pair, (valid_id, "new-key")]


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


@pytest.mark.parametrize("has_schedule", [False, True], ids=["no-schedule", "schedule"])
@pytest.mark.parametrize("has_profile", [False, True], ids=["no-profile", "profile"])
def test_claim_request_is_bodyless_and_parses_data_job(
    managed_service, mock_bloodhound_api, monkeypatch, has_schedule, has_profile
):
    state = mock_bloodhound_api.app.state
    associated_job = load_json("collector_jobs_available_with_jobs.json")["data"][
        "jobs"
    ][1]
    schedule_id = associated_job["job_schedule_id"] if has_schedule else None
    profile_id = associated_job["job_profile_id"] if has_profile else None
    state.collector_job_claim_response.update(
        job_schedule_id=schedule_id, job_profile_id=profile_id
    )
    captured = []
    original = managed_service.client.request

    def request(**kwargs):
        captured.append(kwargs)
        return original(**kwargs)

    monkeypatch.setattr(managed_service.client, "request", request)
    job_id = mock_bloodhound_api.app.state.collector_job_claim_response["id"]
    claimed = managed_service.client.claim_cloud_collector_job(job_id)

    assert claimed == CollectorJob.model_validate(
        mock_bloodhound_api.app.state.collector_job_claim_response
    )
    assert claimed.id == UUID(job_id)
    assert claimed.job_schedule_id == (UUID(schedule_id) if schedule_id else None)
    assert claimed.job_profile_id == (UUID(profile_id) if profile_id else None)
    assert claimed.job_type_id == 7
    assert isinstance(claimed.job_type_id, int)
    assert claimed.version == "v2"
    assert claimed.params == CLAIMED_PARAMS
    assert captured == [
        {
            "method": "POST",
            "path": f"/api/v2/collie-job-queue/{job_id}/claim",
            "before_attempt": None,
            "timeout": (
                bloodhound_enterprise.CLOUD_JOB_CLAIM_CONNECT_TIMEOUT_SECONDS,
                bloodhound_enterprise.CLOUD_JOB_CLAIM_READ_TIMEOUT_SECONDS,
            ),
        }
    ]
    assert mock_bloodhound_api.app.state.collector_job_claim_requests == [
        {"job_id": job_id, "body": b""}
    ]


def test_cloud_poll_claims_retrieves_and_hands_off_authoritative_job(
    managed_service, mock_bloodhound_api, caplog
):
    with caplog.at_level(logging.DEBUG):
        managed_service._poll()

    state = mock_bloodhound_api.app.state
    assert state.managed_events == ["claim", "retrieve", "start_handoff"]
    assert managed_service.secret_requests == ["private-secret-reference"]
    (prepared,) = managed_service.handoffs
    assert prepared.job.params == CLAIMED_PARAMS
    assert prepared.job.status == "claimed"
    assert prepared.credentials == COLLECTOR_SECRETS
    assert state.job_started is False
    assert state.jobs_available_requests == state.jobs_current_requests == 0
    assert state.collector_job_end_requests == []
    for message in ("Job successfully picked up", "Credential retrieval valid"):
        assert any(
            r.levelno == logging.INFO and r.getMessage() == message
            for r in caplog.records
        )
    for forbidden in (
        "private-secret-reference",
        "private-credential-value",
        "test-key",
        "test-id",
    ):
        assert forbidden not in caplog.text
        assert forbidden not in repr(prepared)
        assert all(forbidden not in repr(r.__dict__) for r in caplog.records)


def test_cloud_job_retrieves_full_hierarchy_secret_before_dlt_resolution(
    managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = managed_service
    bhe_credentials = (service.client.token_id, service.client.token_key)
    state = mock_bloodhound_api.app.state
    data_dir = Path(__file__).parent / "test_data"
    params = json.loads((data_dir / "managed_configuration.json").read_text())
    secret_document = (data_dir / "managed_secrets.json").read_text()
    service.worker.collector_name = "example"
    state.collector_job_queue_response["data"]["jobs"][0]["job_key"] = "example"
    state.collector_job_claim_response.update(job_key="example", params=params)
    requests_seen = []

    def get_secret_value(*, SecretId):
        requests_seen.append(SecretId)
        return {"SecretString": secret_document}

    service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=get_secret_value)
    )
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    collector = SimpleNamespace(
        name="example",
        dlt_source=SimpleNamespace(),
        package_version="test",
        metadata=None,
    )
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )
    resolved = {}

    def collect(extension, output_path):
        resolved.update(
            secret_value=dlt.secrets.get(
                "sources.source.example.credentials.secret_value", str
            ),
            workspace=dlt.secrets.get(
                "sources.source.example.credentials.workspace", str
            ),
            limit=dlt.config.get("sources.source.example.selection.limit", int),
        )
        return {"collect": []}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", collect)

    def submit(function, *args, **kwargs):
        future = Future()
        future.set_result(function(*args, **kwargs))
        return future

    monkeypatch.setattr(service.worker.executor, "submit", submit)
    with caplog.at_level(logging.DEBUG):
        service._poll()
        service.jobs._handle_completed_job(state.collector_job_claim_response["id"])

    assert requests_seen == ["private-secret-reference"]
    assert resolved == {
        "secret_value": "retrieved-secret-value",
        "workspace": "job-workspace",
        "limit": 50,
    }
    assert (service.client.token_id, service.client.token_key) == bhe_credentials
    assert state.collector_job_end_requests[0]["body"] == {"outcome": "succeeded"}
    assert "retrieved-secret-value" not in caplog.text


AWS_ACCESS_KEY = "AKIAIOSFODNN7EXAMPLE"
AWS_SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"


@pytest.fixture
def aws_managed_service(managed_service, mock_bloodhound_api):
    state = mock_bloodhound_api.app.state
    managed_service.worker.collector_name = "aws"
    state.collector_job_queue_response["data"]["jobs"][0].update(
        job_key="aws", external_secret_key_id="stale-discovery-key"
    )
    state.collector_job_claim_response.update(
        job_key="aws",
        external_secret_key_id=AWS_ACCESS_KEY,
        params={"custom": {"option": "job-value"}},
    )
    managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(
            get_secret_value=lambda **kwargs: {"SecretString": AWS_SECRET_KEY}
        )
    )
    managed_service.jobs.cloud_job_runner = (
        managed_service.jobs._run_prepared_cloud_job
    )
    return managed_service


@pytest.mark.parametrize(
    "failed", [False, True], ids=["successful-collection", "failed-collection"]
)
@pytest.mark.parametrize(
    "binary_secret", [False, True], ids=["secret-string", "bhe-utf8-binary"]
)
def test_active_aws_poll_uses_claimed_key_and_raw_secret_in_worker_environment(
    aws_managed_service,
    mock_bloodhound_api,
    failed,
    binary_secret,
    monkeypatch,
    tmp_path,
    caplog,
):
    monkeypatch.setenv("AWS_CREDENTIAL_EXPIRATION", "2000-01-01T00:00:00Z")
    scheduler = aws_managed_service
    state = mock_bloodhound_api.app.state
    # Secrets Manager continues using the scheduler's identity. Only the worker
    # receives the customer's pair through its job-scoped environment.
    client = boto3.Session(
        aws_access_key_id="scheduler-key",
        aws_secret_access_key="scheduler-secret",
        region_name="us-east-1",
    ).client("secretsmanager")
    scheduler.jobs.secrets_manager = AWSSecretsManager(client)
    handoffs = []
    runner = scheduler.jobs.cloud_job_runner

    def handoff(prepared):
        handoffs.append(prepared)
        assert prepared.job.external_secret_key_id == AWS_ACCESS_KEY
        assert prepared.credentials == {}
        assert prepared.environment["AWS_ACCESS_KEY_ID"] == AWS_ACCESS_KEY
        assert prepared.environment["AWS_SECRET_ACCESS_KEY"] == AWS_SECRET_KEY
        runner(prepared)

    scheduler.jobs.cloud_job_runner = handoff

    def load_collectors():
        assert state.collector_job_start_requests == [
            (state.collector_job_claim_response["id"], b"")
        ]
        assert dlt.config.get("custom.option", str) == "job-value"
        assert os.environ["AWS_ACCESS_KEY_ID"] == AWS_ACCESS_KEY
        assert os.environ["AWS_SECRET_ACCESS_KEY"] == AWS_SECRET_KEY
        assert "AWS_SESSION_TOKEN" not in os.environ
        assert "AWS_CREDENTIAL_EXPIRATION" not in os.environ
        assert os.environ["AWS_CONFIG_FILE"] == os.devnull
        assert os.environ["AWS_SHARED_CREDENTIALS_FILE"] == os.devnull
        return SimpleNamespace(
            collectors=[
                SimpleNamespace(
                    name="aws",
                    dlt_source=object(),
                    package_version="test",
                    metadata=None,
                )
            ]
        )

    monkeypatch.setattr(
        scheduler_worker.CollectorManager, "from_entrypoint", load_collectors
    )

    def collect(extension, output_path):
        if failed:
            logging.getLogger("example_extension.auth").error(
                "Provider failure: %s", AWS_SECRET_KEY
            )
            raise RuntimeError(AWS_SECRET_KEY)
        (output_path / "graph.json").write_text(Graph(graph={}).model_dump_json())
        return {"collect": ["account"], "convert": ["graph"]}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", collect)

    def submit(function, *args, **kwargs):
        future = Future()
        try:
            future.set_result(function(*args, **kwargs))
        except Exception as error:  # noqa: BLE001 - emulate ProcessPoolExecutor
            future.set_exception(error)
        return future

    monkeypatch.setattr(scheduler.worker.executor, "submit", submit)
    environment = dict(os.environ)
    with Stubber(client) as stubber, caplog.at_level(logging.DEBUG):
        stubber.add_response(
            "get_secret_value",
            (
                {"SecretBinary": AWS_SECRET_KEY.encode()}
                if binary_secret
                else {"SecretString": AWS_SECRET_KEY}
            ),
            {"SecretId": "private-secret-reference"},
        )
        scheduler._poll()
        if not failed:
            result = scheduler.worker.future.result()
            assert AWS_SECRET_KEY not in repr(result)
            assert all(
                AWS_SECRET_KEY not in path.read_text() for path in result.data_files
            )
        scheduler.jobs._handle_completed_job(state.collector_job_claim_response["id"])
        stubber.assert_no_pending_responses()
    assert len(handoffs) == 1
    assert dict(os.environ) == environment
    assert client._request_signer._credentials.access_key == "scheduler-key"
    assert state.collector_job_end_requests[0]["body"]["outcome"] == (
        "failed" if failed else "succeeded"
    )
    assert len(state.managed_ingest_requests) == (0 if failed else 1)
    assert AWS_SECRET_KEY not in repr(state.collector_job_end_requests)
    assert AWS_SECRET_KEY not in caplog.text
    assert AWS_SECRET_KEY not in repr(handoffs)
    assert all(AWS_SECRET_KEY not in repr(record.__dict__) for record in caplog.records)


@pytest.mark.parametrize(
    "field,value",
    [
        ("external_secret_key_id", None),
        ("external_secret_key_id", ""),
        ("external_secret_key_id", "  "),
        ("secret_key_id", None),
        ("secret_key_id", ""),
        ("secret_key_id", "  "),
    ],
)
def test_invalid_aws_metadata_fails_before_start_without_runtime_fallback(
    aws_managed_service, mock_bloodhound_api, field, value, monkeypatch, caplog
):
    monkeypatch.setenv("AWS_PROFILE", "local-profile")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "scheduler-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "scheduler-secret")
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response[field] = value
    requests_seen = []
    get_secret = aws_managed_service.jobs.secrets_manager.get_secret

    def retrieve(reference):
        requests_seen.append(reference)
        return get_secret(reference)

    monkeypatch.setattr(
        aws_managed_service.jobs.secrets_manager, "get_secret", retrieve
    )
    with caplog.at_level(logging.DEBUG):
        aws_managed_service._poll()
    # A null key ID permits a nested document, whose shape requires retrieval.
    assert requests_seen == (
        ["private-secret-reference"] if field == "external_secret_key_id" else []
    )
    assert state.collector_job_start_requests == []
    assert aws_managed_service.worker.executor.submitted == []
    assert state.collector_job_end_requests[0]["body"]["outcome"] == "failed"
    assert AWS_SECRET_KEY not in caplog.text
    assert all(record.exc_info is None for record in caplog.records)


@pytest.mark.parametrize(
    "response",
    [
        {},
        {"SecretString": json.dumps({"aws_secret_access_key": AWS_SECRET_KEY})},
        {"SecretString": json.dumps(COLLECTOR_SECRETS)},
        {"SecretBinary": b"\xff\xfe"},
    ],
)
def test_invalid_raw_aws_payloads_are_not_trimmed_wrapped_or_treated_as_documents(
    aws_managed_service, mock_bloodhound_api, response, caplog
):
    aws_managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=lambda **kwargs: response)
    )
    with caplog.at_level(logging.DEBUG):
        aws_managed_service._poll()
    state = mock_bloodhound_api.app.state
    assert state.collector_job_start_requests == []
    assert aws_managed_service.worker.executor.submitted == []
    assert state.collector_job_end_requests[0]["body"]["outcome"] == "failed"
    assert AWS_SECRET_KEY not in repr(state.collector_job_end_requests)
    assert AWS_SECRET_KEY not in caplog.text


@pytest.mark.parametrize(
    "options",
    [
        {"future_option": None},
        {"future_option": ""},
        {"future_option": "arbitrary\nvalue"},
        {"future_option": [False, 0, {}, []]},
        {"future_option": {"nested": {"enabled": False}}},
    ],
)
def test_raw_credential_jobs_forward_opaque_extension_settings(
    aws_managed_service, mock_bloodhound_api, options, monkeypatch
):
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response["params"] = {"custom": options}
    monkeypatch.setattr(
        aws_managed_service.jobs.secrets_manager,
        "get_secret",
        lambda _: AWS_SECRET_KEY,
    )
    aws_managed_service._poll()
    assert len(state.collector_job_start_requests) == 1
    submitted = aws_managed_service.worker.executor.submitted[0][0]
    assert submitted[3] == state.collector_job_claim_response["params"]
    assert submitted[3]["custom"] == options
    assert submitted[4] == {}
    assert submitted[6]["AWS_ACCESS_KEY_ID"] == AWS_ACCESS_KEY
    assert submitted[6]["AWS_SECRET_ACCESS_KEY"] == AWS_SECRET_KEY
    assert state.collector_job_end_requests == []


def test_missing_new_bhe_job_field_rejects_claim_before_start(
    aws_managed_service, mock_bloodhound_api
):
    state = mock_bloodhound_api.app.state
    del state.collector_job_claim_response["external_secret_key_id"]
    with pytest.raises(CloudJobProcessingError):
        aws_managed_service.jobs._poll_cloud_jobs()
    assert state.collector_job_start_requests == []
    assert aws_managed_service.worker.executor.submitted == []


def test_raw_aws_key_secret_not_reinterpreted_for_other_collectors(
    managed_service, mock_bloodhound_api
):
    managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(
            get_secret_value=lambda **kwargs: {"SecretString": AWS_SECRET_KEY}
        )
    )
    managed_service._poll()
    assert managed_service.handoffs == []
    assert (
        mock_bloodhound_api.app.state.collector_job_end_requests[0]["body"]["outcome"]
        == "failed"
    )


def test_aws_missing_secret_reports_sanitized_failure_before_start(
    aws_managed_service, mock_bloodhound_api, caplog
):
    def missing_secret(**kwargs):
        raise ClientError(
            {
                "Error": {
                    "Code": "ResourceNotFoundException",
                    "Message": "Secret does not exist",
                }
            },
            "GetSecretValue",
        )

    aws_managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=missing_secret)
    )
    with caplog.at_level(logging.DEBUG):
        aws_managed_service._poll()
    state = mock_bloodhound_api.app.state
    assert state.collector_job_start_requests == []
    assert aws_managed_service.worker.executor.submitted == []
    assert state.collector_job_end_requests[0]["body"] == {
        "outcome": "failed",
        "failure_message": "Credential secret not found",
    }
    assert AWS_SECRET_KEY not in caplog.text


@pytest.mark.parametrize("error_type", [RuntimeError, SecretPermissionError])
def test_aws_preparation_does_not_expose_secret_reader_payloads(
    aws_managed_service, mock_bloodhound_api, monkeypatch, caplog, error_type
):
    def fail_reader(reference):
        error = error_type(f"AccessDenied for {AWS_ACCESS_KEY}: {AWS_SECRET_KEY}")
        if isinstance(error, SecretPermissionError):
            error.context.update(
                aws_error_code=AWS_SECRET_KEY, RequestId=AWS_ACCESS_KEY
            )
        raise error

    monkeypatch.setattr(
        aws_managed_service.jobs.secrets_manager, "get_secret", fail_reader
    )
    with caplog.at_level(logging.DEBUG):
        aws_managed_service._poll()
    state = mock_bloodhound_api.app.state
    assert state.collector_job_start_requests == []
    assert aws_managed_service.worker.executor.submitted == []
    assert state.collector_job_end_requests[0]["body"] == {
        "outcome": "failed",
        "failure_message": (
            "AWS secret access denied"
            if error_type is SecretPermissionError
            else "Credential secret retrieval failed"
        ),
    }
    assert error_type.__name__ in caplog.text
    for value in (AWS_ACCESS_KEY, AWS_SECRET_KEY):
        assert value not in caplog.text
        assert value not in repr(state.collector_job_end_requests)
        assert all(value not in repr(record.__dict__) for record in caplog.records)


@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
@pytest.mark.parametrize("raw_key", [False, True], ids=["nested-document", "raw-key"])
@pytest.mark.parametrize(
    "failure,expected,summary",
    [
        ("region", "AWS_DEFAULT_REGION", "AWS credentials unavailable"),
        ("credentials", "NoCredentialsError", "AWS credentials unavailable"),
        (
            "refresh",
            "refreshed credentials are still expired",
            "AWS credentials unavailable",
        ),
        (
            "ExpiredTokenException",
            "ExpiredTokenException",
            "AWS credentials unavailable",
        ),
        ("AccessDeniedException", "secret permissions", "AWS secret access denied"),
        ("kms", "kms:Decrypt", "AWS secret access denied"),
        ("DecryptionFailure", "KMS key permissions", "AWS secret retrieval failed"),
        (
            "ResourceNotFoundException",
            "secret identifier",
            "Credential secret not found",
        ),
        ("sts", "role trust conditions", "AWS credentials unavailable"),
        ("timeout", "ReadTimeoutError", "AWS secret retrieval failed"),
        ("network", "EndpointConnectionError", "AWS secret retrieval failed"),
        ("provider", "credential provider", "AWS credentials unavailable"),
        ("metadata", "MetadataRetrievalError", "AWS credentials unavailable"),
        ("parameter", "parameter validation", "AWS secret retrieval failed"),
        ("tainted", "AWS operation returned Unknown", "AWS secret retrieval failed"),
    ],
)
def test_aws_preparation_keeps_safe_runtime_diagnostics(
    aws_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    caplog,
    level,
    raw_key,
    failure,
    expected,
    summary,
):
    from botocore.exceptions import (
        CredentialRetrievalError,
        EndpointConnectionError,
        MetadataRetrievalError,
        NoCredentialsError,
        NoRegionError,
        ParamValidationError,
        ReadTimeoutError,
    )

    payload = f"{AWS_ACCESS_KEY} {AWS_SECRET_KEY} private-runtime-session-token"
    errors = {
        "region": NoRegionError(),
        "credentials": NoCredentialsError(),
        "refresh": RuntimeError(
            "Credentials were refreshed, but the refreshed credentials are still expired."
        ),
        "timeout": ReadTimeoutError(
            endpoint_url=f"https://example.test/?token={payload}"
        ),
        "network": EndpointConnectionError(
            endpoint_url=f"https://example.test/?token={payload}"
        ),
        "provider": CredentialRetrievalError(
            provider="custom-process", error_msg=payload
        ),
        "metadata": MetadataRetrievalError(
            error_msg=f"Received non 200 response 403 from container metadata: {payload}"
        ),
        "parameter": ParamValidationError(
            report=f"Invalid WebIdentityToken: {payload}"
        ),
    }
    request_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    operation = "AssumeRoleWithWebIdentity" if failure == "sts" else "GetSecretValue"
    code = "AccessDeniedException" if failure in ("kms", "sts") else failure
    if failure == "tainted":
        operation, code, request_id = AWS_ACCESS_KEY, AWS_SECRET_KEY, AWS_SECRET_KEY
    error = errors.get(failure) or ClientError(
        {
            "Error": {
                "Code": code,
                "Message": payload + (" kms:Decrypt" if failure == "kms" else ""),
            },
            "ResponseMetadata": {
                "RequestId": request_id,
                "HTTPStatusCode": AWS_SECRET_KEY if failure == "tainted" else 403,
                "RetryAttempts": AWS_SECRET_KEY if failure == "tainted" else 2,
            },
        },
        operation,
    )

    def fail(*args, **kwargs):
        raise error

    # Cover both SDK construction (including workload STS) and retrieval failures.
    monkeypatch.setattr("openhound.core.clients.aws_secrets_manager.boto3.client", fail)
    aws_managed_service.jobs.secrets_manager = AWSSecretsManager(
        None
        if failure in ("region", "sts")
        else SimpleNamespace(
            get_secret_value=fail,
            meta=SimpleNamespace(
                region_name=AWS_SECRET_KEY if failure == "tainted" else "us-west-2"
            ),
        )
    )
    state = mock_bloodhound_api.app.state
    if not raw_key:
        state.collector_job_claim_response["external_secret_key_id"] = None
    with caplog.at_level(level):
        aws_managed_service._poll()

    record = next(
        r for r in caplog.records if "Cannot prepare Cloud Collection job" in r.getMessage()
    )
    assert record.levelno == logging.ERROR
    assert "OpenHound runtime secret retrieval failed" in record.getMessage()
    assert expected in record.getMessage()
    assert record.sdk_exception_type == type(error).__name__
    if failure == "tainted":
        assert record.aws_operation == "AWS operation"
        assert record.aws_error_code == "Unknown"
        assert all(
            key not in record.__dict__
            for key in ("region", "RequestId", "HTTPStatusCode", "RetryAttempts")
        )
    elif isinstance(error, ClientError):
        assert record.aws_operation == operation
        assert record.aws_error_code == code
        assert record.RequestId == request_id
        assert record.HTTPStatusCode == 403
        assert record.RetryAttempts == 2
    if failure not in ("region", "sts", "tainted"):
        assert record.region == "us-west-2"
    if failure == "provider":
        assert record.credential_provider == "custom-process"
    if failure == "metadata":
        assert record.credential_endpoint_http_status == 403
    assert state.collector_job_end_requests[0]["body"] == {
        "outcome": "failed",
        "failure_message": summary,
    }
    assert state.collector_job_start_requests == []
    assert aws_managed_service.worker.executor.submitted == []
    for forbidden in (AWS_ACCESS_KEY, AWS_SECRET_KEY, "private-runtime-session-token"):
        assert forbidden not in caplog.text
        assert all(forbidden not in repr(r.__dict__) for r in caplog.records)
        assert forbidden not in repr(state.collector_job_end_requests)
    assert all(r.exc_info is None for r in caplog.records)


@pytest.mark.parametrize("collector_name", ["aws", "other"])
def test_workers_keep_generic_document_validation(collector_name):
    with pytest.raises(CloudConfigurationError, match="nested TOML sections"):
        _subprocess_collect(collector_name, "job", {"flat": "invalid"}, {}, True)


@pytest.mark.parametrize(
    "params",
    [
        {"credentials": {"token": "opaque"}},
        {"sources": {"credentials": {"references": ["opaque"]}}},
        {"sources": {"source": {"credentials": {"token": "opaque"}}}},
        {"sources": {"example": {"credentials": {"references": ["opaque"]}}}},
        {"custom_pipeline": {"credentials": {"references": ["opaque"]}}},
        {
            "custom_pipeline": {
                "sources": {"source": {"example": {"credentials": {"token": "opaque"}}}}
            }
        },
    ],
)
def test_raw_credential_jobs_preserve_custom_configuration_layouts(
    aws_managed_service, mock_bloodhound_api, params
):
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response["params"] = params
    aws_managed_service._poll()
    assert len(state.collector_job_start_requests) == 1
    submitted = aws_managed_service.worker.executor.submitted[0][0]
    assert submitted[3] == params
    assert state.collector_job_end_requests == []


@pytest.mark.parametrize("key", ["nonstandard-key", "ASIAIOSFODNN7EXAMPLE", "key\n"])
@pytest.mark.parametrize(
    "secret", ["short", "%" * 41, '"quoted-key"', '["key"]', " key\n"]
)
def test_nonstandard_raw_keys_reach_handoff_unchanged(
    aws_managed_service, mock_bloodhound_api, key, secret
):
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response["external_secret_key_id"] = key
    aws_managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=lambda **kwargs: {"SecretString": secret})
    )
    aws_managed_service._poll()
    submitted = aws_managed_service.worker.executor.submitted[0][0]
    assert submitted[4] == {}
    assert submitted[6]["AWS_ACCESS_KEY_ID"] == key
    assert submitted[6]["AWS_SECRET_ACCESS_KEY"] == secret
    assert len(state.collector_job_start_requests) == 1


@pytest.mark.parametrize("reference", [" reference with spaces", "reference\nother"])
def test_aws_secret_reference_is_passed_to_reader_unchanged(
    aws_managed_service, mock_bloodhound_api, monkeypatch, reference
):
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response["secret_key_id"] = reference
    seen = []

    def retrieve(value):
        seen.append(value)
        return AWS_SECRET_KEY

    monkeypatch.setattr(
        aws_managed_service.jobs.secrets_manager, "get_secret", retrieve
    )
    aws_managed_service._poll()
    assert seen == [reference]
    assert len(state.collector_job_start_requests) == 1


@pytest.mark.parametrize(
    "document", [{}, {"custom": {"nested": [None, {}, [], False, 0, ""]}}]
)
def test_nested_credential_values_reach_runner_unchanged(managed_service, document):
    managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(
            get_secret_value=lambda **kwargs: {"SecretString": json.dumps(document)}
        )
    )
    managed_service._poll()
    assert managed_service.handoffs[0].credentials == document


@pytest.mark.parametrize(
    "association_index", [0, 1], ids=["null-associations", "uuid-associations"]
)
def test_cloud_poll_starts_claimed_job_and_tracks_worker(
    managed_service, mock_bloodhound_api, monkeypatch, association_index
):
    service = managed_service
    state = mock_bloodhound_api.app.state
    associated_job = load_json("collector_jobs_available_with_jobs.json")["data"][
        "jobs"
    ][association_index]
    for field in ("job_schedule_id", "job_profile_id"):
        state.collector_job_queue_response["data"]["jobs"][0][field] = associated_job[
            field
        ]
        state.collector_job_claim_response[field] = associated_job[field]
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    future = Future()
    submitted = []

    def submit(*args, **kwargs):
        assert state.collector_job_start_requests == [
            (state.collector_job_claim_response["id"], b"")
        ]
        submitted.append(args)
        return future

    monkeypatch.setattr(service.worker.executor, "submit", submit)

    service._poll()

    job_id = state.collector_job_claim_response["id"]
    assert state.managed_events == ["claim", "retrieve"]
    assert submitted == [
        (
            _subprocess_collect,
            "openhound-sample",
            job_id,
            CLAIMED_PARAMS,
            COLLECTOR_SECRETS,
            True,
        )
    ]
    assert service.worker.job_running == job_id
    assert service.worker.future is future

    service.jobs.next_heartbeat_at = 0
    service._poll()
    assert len(state.collector_job_claim_requests) == 1
    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]

    state.collector_job_queue_response = load_json(
        "collector_jobs_available_empty.json"
    )
    future.set_result(Result(results={}, job_id=job_id))
    service._poll()
    assert state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "succeeded"}}
    ]
    assert service.worker.job_running is service.worker.future is None


@pytest.mark.parametrize("managed", [False, True], ids=["standard", "managed"])
def test_scheduler_modes_run_the_same_collection_worker(
    make_service, managed_service, mock_bloodhound_api, monkeypatch, managed
):
    status = SchedulerStatus() if managed else None
    service = make_service(managed=managed, status=status)
    state = mock_bloodhound_api.app.state
    if status is not None:
        service.jobs.secrets_manager = managed_service.jobs.secrets_manager
        status.start()

    collector = SimpleNamespace(
        name="openhound-sample", package_version="test", metadata=None
    )
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )

    def pipeline(extension, output_path=None, *, on_phase=None):
        assert extension is collector
        assert (on_phase is not None) is managed
        if on_phase is not None:
            on_phase("collecting")
        graph = Graph(graph={}).model_dump_json()
        if output_path is None:
            service.client.ingest(graph)
        else:
            (output_path / "graph.json").write_text(graph)
        return {"collect": [], "convert": []}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", pipeline)

    clock = FakeClock()
    clock.install(monkeypatch)
    service._poll()
    ((args, kwargs, future),) = service.worker.executor.submitted
    target, *worker_args = args
    assert target is _subprocess_collect
    assert service.worker.future is future
    clock.now = cloud_jobs.HEARTBEAT_INTERVAL
    service._poll()
    monkeypatch.setattr(scheduler_worker.signal, "signal", lambda *args: None)
    result = target(*worker_args, **kwargs)
    assert state.managed_ingest_requests == []
    future.set_result(result)
    if status is not None:
        assert status.snapshot()["jobs"][result.job_id]["state"] == "awaiting_upload"
    service._shutdown()

    assert service.worker.job_running is service.worker.future is None
    if status is not None:
        job_id = state.collector_job_claim_response["id"]
        assert state.collector_job_heartbeat_requests == [(job_id, b"")]
        assert result.job_id == job_id
        assert result.output_path is not None
        assert not result.output_path.exists()
        assert state.managed_ingest_requests == [job_id]
        assert state.collector_job_end_requests == [
            {"job_id": job_id, "body": {"outcome": "succeeded"}}
        ]
        assert state.ingest_requests == 0
        assert not state.job_ended
        assert status.snapshot()["jobs"] == {}
    else:
        assert result.job_id == 123
        assert state.collector_job_heartbeat_requests == []
        assert state.jobs_current_requests == 1
        assert result.output_path is None
        assert state.ingest_requests == 1
        assert state.job_ended
        assert state.collector_job_end_requests == []


@pytest.mark.parametrize(
    "committed", [False, True], ids=["before-start", "lost-response"]
)
@pytest.mark.parametrize(
    "error",
    [
        requests.Timeout("raw-provider-secret"),
        requests.ConnectionError("raw-provider-secret"),
        BloodHoundHTTPError("raw-provider-secret", 503),
    ],
    ids=["timeout", "connection-error", "http-503"],
)
def test_cloud_start_failure_retries_prepared_job_before_discovery(
    stateful_managed_service, mock_bloodhound_api, monkeypatch, caplog, committed, error
):
    service = stateful_managed_service
    jobs = service.jobs
    worker = service.worker
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    jobs.cloud_job_runner = jobs._run_prepared_cloud_job
    job_id = state.collector_job_claim_response["id"]
    original = service.client.request
    starts = []

    def flaky_request(**kwargs):
        if kwargs["path"].endswith("/start"):
            assert jobs._pending_cloud_claim == job_id
            assert jobs._pending_cloud_start is not None
            starts.append(kwargs["path"])
            if len(starts) <= 3:
                if committed:
                    original(**kwargs)
                raise error
        return original(**kwargs)

    monkeypatch.setattr(service.client, "request", flaky_request)

    with caplog.at_level(logging.DEBUG):
        for _ in range(3):
            with pytest.raises(CloudJobProcessingError) as raised:
                jobs._poll_cloud_jobs()
            assert "raw-provider-secret" not in "".join(
                traceback.format_exception(raised.value)
            )
            assert jobs._pending_cloud_claim == job_id
            assert jobs._pending_cloud_start is not None
            assert str(jobs._pending_cloud_start.job.id) == job_id
            assert "private-credential-value" not in repr(jobs._pending_cloud_start)
            assert worker.future is worker.job_running is None
            assert worker.executor.submitted == []
            assert state.collector_job_end_requests == []
            assert state.collector_job_heartbeat_requests == []
            assert jobs.next_heartbeat_at is None
            assert state.collector_job_claim_response["status"] == (
                "running" if committed else "claimed"
            )

        # Recovery must repeat start, not claim: BHE rejects re-claim of a running job.
        service._poll()

    assert starts == [f"/api/v2/collie-job-queue/{job_id}/start"] * 4
    assert state.collector_job_claim_requests == [{"job_id": job_id, "body": b""}]
    assert len(state.collector_job_queue_requests) == 1
    assert state.management_available_requests == 0
    assert service.secret_requests == ["private-secret-reference"]
    assert jobs._pending_cloud_claim is jobs._pending_cloud_start is None
    assert worker.job_running == job_id
    assert state.collector_job_claim_response["status"] == "running"
    (submission,) = worker.executor.submitted
    args, _, future = submission
    assert args[1:] == (
        "openhound-sample",
        job_id,
        CLAIMED_PARAMS,
        COLLECTOR_SECRETS,
        True,
    )
    assert worker.future is future
    for forbidden in ("raw-provider-secret", "private-credential-value"):
        assert forbidden not in caplog.text
        assert all(forbidden not in repr(record.__dict__) for record in caplog.records)

    service._poll()
    assert len(starts) == 4
    assert len(worker.executor.submitted) == 1

    state.collector_job_queue_response = load_json(
        "collector_jobs_available_empty.json"
    )
    future.set_result(Result(results={}, job_id=job_id))
    service._poll()
    assert state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "succeeded"}}
    ]
    assert worker.job_running is worker.future is None


@pytest.mark.parametrize("status", [404, 409])
@pytest.mark.parametrize("lost_response_first", [False, True])
def test_cloud_start_rejection_clears_preparation_and_allows_next_job(
    stateful_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    status,
    lost_response_first,
):
    service = stateful_managed_service
    jobs = service.jobs
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    jobs.cloud_job_runner = jobs._run_prepared_cloud_job
    original = service.client.start_cloud_collector_job

    def lost_response(job_id, **kwargs):
        original(job_id)
        raise requests.Timeout("raw-provider-secret")

    if lost_response_first:
        monkeypatch.setattr(service.client, "start_cloud_collector_job", lost_response)
        with pytest.raises(CloudJobProcessingError):
            jobs._poll_cloud_jobs()
        assert jobs._pending_cloud_start is not None

    monkeypatch.setattr(service.client, "start_cloud_collector_job", original)
    state.collector_job_start_statuses = [status]
    with pytest.raises(CloudJobProcessingError):
        jobs._poll_cloud_jobs()

    assert jobs._pending_cloud_claim is jobs._pending_cloud_start is None
    assert service.worker.future is service.worker.job_running is None
    assert service.worker.executor.submitted == []
    assert len(state.collector_job_queue_requests) == 1
    assert len(state.collector_job_claim_requests) == 1
    assert state.collector_job_end_requests == []

    # BHE no longer permits this start; discovery can now select another job.
    job_b = state.collector_job_queue_response["data"]["jobs"][1]
    state.collector_job_queue_response["data"]["jobs"] = [job_b]
    state.collector_job_claim_response.update(id=job_b["id"], status="claimed")
    state.collector_job_active_id = None
    service._poll()
    assert len(state.collector_job_queue_requests) == 2
    assert service.worker.job_running == job_b["id"]
    assert len(service.worker.executor.submitted) == 1


def test_cloud_expired_claim_start_rejection_clears_preparation(
    stateful_managed_service, mock_bloodhound_api, monkeypatch
):
    service = stateful_managed_service
    jobs = service.jobs
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    jobs.cloud_job_runner = jobs._run_prepared_cloud_job
    original = service.client.start_cloud_collector_job

    def unavailable(job_id, **kwargs):
        raise requests.Timeout("raw-provider-secret")

    monkeypatch.setattr(service.client, "start_cloud_collector_job", unavailable)
    with pytest.raises(CloudJobProcessingError):
        jobs._poll_cloud_jobs()
    assert jobs._pending_cloud_start is not None

    state.collector_job_claim_response["claim_expires_at"] = (
        datetime.now(UTC) - timedelta(seconds=1)
    ).isoformat()
    monkeypatch.setattr(service.client, "start_cloud_collector_job", original)
    with pytest.raises(CloudJobProcessingError):
        jobs._poll_cloud_jobs()
    assert jobs._pending_cloud_claim is jobs._pending_cloud_start is None
    assert service.worker.executor.submitted == []
    assert state.collector_job_end_requests == []


@pytest.mark.parametrize(
    "document",
    [
        "plain-secret",
        '{"malformed":',
        '{"value":"  "}',
        '{"value":null}',
        '{"value":[]}',
        '{"value":NaN}',
        '{" ":"private-credential-value"}',
    ],
)
def test_invalid_cloud_credentials_end_failed_without_start(
    managed_service, mock_bloodhound_api, document, caplog
):
    state = mock_bloodhound_api.app.state

    def retrieve(*, SecretId):
        state.managed_events.append("retrieve")
        return {"SecretString": document}

    managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=retrieve)
    )
    with caplog.at_level(logging.DEBUG):
        managed_service._poll()

    assert state.managed_events == ["claim", "retrieve", "end"]
    assert state.collector_job_end_requests == [
        {
            "job_id": state.collector_job_claim_response["id"],
            "body": {
                "outcome": "failed",
                "failure_message": "Credential document is invalid",
            },
        }
    ]
    assert managed_service.handoffs == []
    assert state.job_started is False
    assert "Credential retrieval valid" not in caplog.text
    assert "private-credential-value" not in caplog.text
    assert all(r.exc_info is None for r in caplog.records)


@pytest.mark.parametrize("reference", [None, "  "])
def test_missing_cloud_secret_reference_fails_without_local_fallback(
    managed_service, mock_bloodhound_api, monkeypatch, reference
):
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__CREDENTIALS", "local-credentials")
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response["secret_key_id"] = reference
    managed_service._poll()

    assert state.managed_events == ["claim", "end"]
    assert managed_service.secret_requests == managed_service.handoffs == []
    assert (
        state.collector_job_end_requests[0]["body"]["failure_message"]
        == "Credential document is invalid"
    )


@pytest.mark.parametrize(
    "error,summary",
    [
        (
            ClientError(
                {
                    "Error": {
                        "Code": "AccessDeniedException",
                        "Message": "The workload role cannot read openhound/job",
                    }
                },
                "GetSecretValue",
            ),
            "AWS secret access denied",
        ),
        (
            ClientError(
                {
                    "Error": {
                        "Code": "ResourceNotFoundException",
                        "Message": "Secret does not exist in this region",
                    }
                },
                "GetSecretValue",
            ),
            "Credential secret not found",
        ),
        (
            RuntimeError("private-credential-value"),
            "AWS secret retrieval failed",
        ),
    ],
    ids=["aws-permission-error", "aws-missing-secret", "unexpected-reader-error"],
)
def test_secret_retrieval_failure_keeps_safe_diagnostics_and_reports_safe_summary(
    managed_service, mock_bloodhound_api, caplog, error, summary
):
    state = mock_bloodhound_api.app.state

    def retrieve(*, SecretId):
        state.managed_events.append("retrieve")
        raise error

    managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=retrieve)
    )
    with caplog.at_level(logging.DEBUG):
        managed_service._poll()

    assert state.managed_events == ["claim", "retrieve", "end"]
    assert state.collector_job_end_requests[0]["body"] == {
        "outcome": "failed",
        "failure_message": summary,
    }
    assert managed_service.handoffs == []
    assert "Reporting this job failed" in caplog.text
    failure_log = next(
        r for r in caplog.records if "Cannot prepare Cloud Collection job" in r.getMessage()
    )
    assert failure_log.secret_id == state.collector_job_claim_response["secret_key_id"]
    if isinstance(error, ClientError):
        assert error.response["Error"]["Message"] not in caplog.text
        assert failure_log.aws_operation == "GetSecretValue"
        assert failure_log.aws_error_code == error.response["Error"]["Code"]
        assert failure_log.sdk_exception_type == "ClientError"
    assert "private-credential-value" not in caplog.text
    assert all(
        "private-credential-value" not in repr(r.__dict__) for r in caplog.records
    )


@pytest.mark.parametrize("status", [409, 404, 400, 503])
def test_failed_claim_does_not_retrieve_or_end(
    managed_service, mock_bloodhound_api, monkeypatch, caplog, status
):
    state = mock_bloodhound_api.app.state
    attempts = (
        bloodhound_enterprise.CLOUD_JOB_CLAIM_MAX_ATTEMPTS if status == 503 else 1
    )
    state.collector_job_claim_statuses = [status] * attempts
    delays = []
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with caplog.at_level(logging.DEBUG):
        if status == 409:
            managed_service._poll()
        else:
            with pytest.raises(CloudJobProcessingError) as raised:
                managed_service.jobs._poll_cloud_jobs()
            assert "raw-provider-secret" not in "".join(
                traceback.format_exception(raised.value)
            )

    assert state.managed_events == ["claim"] * attempts
    assert delays == [bloodhound_enterprise.CLOUD_JOB_CLAIM_RETRY_DELAY_SECONDS] * (
        attempts - 1
    )
    assert managed_service.secret_requests == managed_service.handoffs == []
    assert state.collector_job_end_requests == []
    assert "Job successfully picked up" not in caplog.text
    assert "Credential validation failed" not in caplog.text
    assert "raw-provider-secret" not in caplog.text


@pytest.mark.parametrize(
    "error",
    [
        BloodHoundHTTPError("raw-provider-secret", 429),
        BloodHoundHTTPError("raw-provider-secret", 502),
        requests.ConnectionError("raw-provider-secret"),
        requests.Timeout("raw-provider-secret"),
    ],
)
def test_claim_retries_ambiguous_transient_failure_for_same_id(
    managed_service, mock_bloodhound_api, monkeypatch, error
):
    original = managed_service.client.request
    claims = []
    delays = []

    def flaky_request(**kwargs):
        if kwargs["path"].endswith("/claim"):
            claims.append(kwargs["path"])
            if len(claims) == 1:
                raise error
        return original(**kwargs)

    monkeypatch.setattr(managed_service.client, "request", flaky_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)
    managed_service._poll()

    assert len(claims) == 2 and claims[0] == claims[1]
    assert delays == [bloodhound_enterprise.CLOUD_JOB_CLAIM_RETRY_DELAY_SECONDS]
    assert mock_bloodhound_api.app.state.managed_events == [
        "claim",
        "retrieve",
        "start_handoff",
    ]


def test_invalid_claim_response_redacts_parsing_error(
    mock_service, mock_bloodhound_api, caplog
):
    mock_bloodhound_api.app.state.collector_job_claim_response["id"] = (
        "private-credential-value"
    )
    with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError) as raised:
        mock_service.client.claim_cloud_collector_job("job-id")
    assert "private-credential-value" not in "".join(
        traceback.format_exception(raised.value)
    )
    assert "private-credential-value" not in caplog.text


@pytest.mark.parametrize("resolved_status", [200, 404])
def test_exhausted_credential_failure_end_is_retained_and_retried_before_discovery(
    managed_service, mock_bloodhound_api, monkeypatch, caplog, resolved_status
):
    state = mock_bloodhound_api.app.state
    from botocore.exceptions import NoCredentialsError

    def unavailable(**kwargs):
        raise NoCredentialsError()

    managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(get_secret_value=unavailable)
    )
    max_attempts = bloodhound_enterprise.CLOUD_JOB_END_MAX_ATTEMPTS
    state.collector_job_end_statuses = [503] * max_attempts
    delays = []
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with (
        caplog.at_level(logging.DEBUG),
        pytest.raises(CloudJobProcessingError) as raised,
    ):
        managed_service.jobs._poll_cloud_jobs()
    assert (
        managed_service.jobs._pending_cloud_failure
        == state.collector_job_claim_response["id"]
    )
    assert "raw-provider-secret" not in "".join(
        traceback.format_exception(raised.value)
    )
    assert "raw-provider-secret" not in caplog.text
    assert all("raw-provider-secret" not in repr(r.__dict__) for r in caplog.records)
    assert delays == [bloodhound_enterprise.CLOUD_JOB_END_RETRY_DELAY_SECONDS] * (
        max_attempts - 1
    )

    state.collector_job_end_statuses = [resolved_status]
    managed_service._poll()
    assert managed_service.jobs._pending_cloud_failure is None
    assert all(
        request["body"]["failure_message"] == "AWS credentials unavailable"
        for request in state.collector_job_end_requests
    )
    assert (
        len(state.collector_job_queue_requests)
        == len(state.collector_job_claim_requests)
        == 1
    )
    assert state.managed_events == ["claim"] + ["end"] * (max_attempts + 1)
    assert managed_service.handoffs == []
    assert delays == [bloodhound_enterprise.CLOUD_JOB_END_RETRY_DELAY_SECONDS] * (
        max_attempts - 1
    )


def test_cloud_poll_skips_nonmatching_queue_entries(
    managed_service, mock_bloodhound_api
):
    state = mock_bloodhound_api.app.state
    jobs = state.collector_job_queue_response["data"]["jobs"]
    jobs.insert(
        0,
        {
            **jobs[0],
            "job_key": "other-collector",
            "id": "22222222-2222-2222-2222-222222222222",
        },
    )
    managed_service._poll()
    assert (
        state.collector_job_claim_requests[0]["job_id"]
        == "11111111-1111-1111-1111-111111111111"
    )


def test_cloud_runtime_dependency_fails_before_claim_or_legacy_work(
    managed_service, mock_bloodhound_api
):
    managed_service.jobs.cloud_job_runner = None
    with pytest.raises(
        CloudRuntimeUnavailableError, match="Cloud Collection runtime is required"
    ):
        managed_service.jobs._poll_cloud_jobs()
    state = mock_bloodhound_api.app.state
    assert (
        state.collector_job_claim_requests == state.collector_job_queue_requests == []
    )
    assert state.jobs_available_requests == state.jobs_current_requests == 0
    assert state.job_started is False


def test_mode_config_routes_scheduler_to_cloud_dependency(make_service, monkeypatch):
    monkeypatch.setenv("OPENHOUND__MANAGED", "true")
    service = make_service(managed=None)
    assert isinstance(service.jobs, cloud_jobs.CloudJobs)
    assert service.jobs.cloud_job_runner == service.jobs._run_prepared_cloud_job


def test_runtime_failure_is_sanitized_and_not_reported_as_credential_failure(
    managed_service, mock_bloodhound_api, caplog
):
    def fail_start(prepared):
        raise ValueError(str(prepared.credentials))

    managed_service.jobs.cloud_job_runner = fail_start
    with (
        caplog.at_level(logging.DEBUG),
        pytest.raises(CloudJobProcessingError) as raised,
    ):
        managed_service.jobs._poll_cloud_jobs()
    assert "private-credential-value" not in "".join(
        traceback.format_exception(raised.value)
    )
    assert "private-credential-value" not in caplog.text
    assert "Credential validation failed" not in caplog.text
    assert mock_bloodhound_api.app.state.collector_job_end_requests == []


def test_valid_generic_nested_json_is_handed_off_without_field_schema(managed_service):
    credentials = {
        "sources": {
            "source": {"aws": {"arbitrary_field": {"nested": ["value", False, 0, 1.5]}}}
        }
    }
    managed_service.jobs.secrets_manager = AWSSecretsManager(
        SimpleNamespace(
            get_secret_value=lambda **kwargs: {"SecretString": json.dumps(credentials)}
        )
    )
    managed_service._poll()
    assert managed_service.handoffs[0].credentials == credentials


def test_cloud_scheduler_logs_failure_once_and_retries_reporting_next_poll(
    managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response["secret_key_id"] = None
    original_end = managed_service.client.end_cloud_collector_job
    reports = []
    pending_at_sleep = []

    def end_job(*args, **kwargs):
        reports.append((args, kwargs["failure_message"]))
        if len(reports) == 1:
            raise requests.Timeout("raw-provider-secret")
        return original_end(*args, **kwargs)

    def next_poll(seconds):
        assert seconds == managed_service.interval
        pending_at_sleep.append(managed_service.jobs._pending_cloud_failure)
        if len(pending_at_sleep) == 2:
            managed_service.exit = True

    monkeypatch.setattr(managed_service.client, "end_cloud_collector_job", end_job)
    monkeypatch.setattr(scheduler_service, "wait_for_shutdown", lambda delay, _: next_poll(delay))
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)

    with caplog.at_level(logging.DEBUG):
        managed_service.start()

    assert reports == [reports[0], reports[0]]
    assert pending_at_sleep == [state.collector_job_claim_response["id"], None]
    assert (
        len(state.collector_job_queue_requests)
        == len(state.collector_job_claim_requests)
        == 1
    )
    assert managed_service.handoffs == []
    assert [
        r.getMessage() for r in caplog.records if "poll failed" in r.getMessage()
    ] == [
        f"Cloud Collection scheduler poll failed; retrying next poll in {managed_service.interval} seconds."
    ]
    assert not any(
        r.getMessage() == "Cloud Collection job processing failed."
        for r in caplog.records
    )
    assert "raw-provider-secret" not in caplog.text
    assert all("raw-provider-secret" not in repr(r.__dict__) for r in caplog.records)


@pytest.mark.parametrize(
    "stage,failure,expected",
    [
        ("poll", "region", "AWS_DEFAULT_REGION"),
        ("poll", "provider", "custom-process"),
        ("end", "document", "non-empty token_id"),
    ],
)
def test_cloud_401_refresh_failure_is_visible_without_debug_logging(
    managed_service, mock_bloodhound_api, monkeypatch, caplog, stage, failure, expected
):
    from botocore.exceptions import CredentialRetrievalError, NoRegionError

    secret_requests = []

    def retrieve(*, SecretId):
        secret_requests.append(SecretId)
        if failure == "region":
            raise NoRegionError()
        if failure == "provider":
            raise CredentialRetrievalError(
                provider="custom-process", error_msg="private-refresh-token"
            )
        return {"SecretString": '{"token_key":"private-refresh-token"}'}

    provider = AWSBHECredentials(
        "openhound/bhe", AWSSecretsManager(SimpleNamespace(get_secret_value=retrieve))
    )
    managed_service.client._credential_refresh = provider.refresh
    requests_made = []

    def unauthorized(self, **kwargs):
        requests_made.append(kwargs["path"])
        raise BloodHoundHTTPError("API token expired", 401)

    def next_poll(seconds):
        assert seconds == managed_service.interval
        if stage == "end":
            assert managed_service.jobs._pending_cloud_failure is not None
            # Let shutdown reconcile the retained report after the logged failure.
            monkeypatch.setattr(
                managed_service.client,
                "end_cloud_collector_job",
                lambda *args, **kwargs: None,
            )
        managed_service.exit = True

    monkeypatch.setattr(bloodhound.BloodHound, "request", unauthorized)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    monkeypatch.setattr(scheduler_service, "wait_for_shutdown", lambda delay, _: next_poll(delay))
    if stage == "end":
        managed_service.jobs._pending_cloud_failure = (
            "11111111-1111-1111-1111-111111111111"
        )

    with caplog.at_level(logging.INFO):
        managed_service.start()

    assert len(requests_made) == 1
    assert secret_requests == ["openhound/bhe"]
    failures = [
        r for r in caplog.records if "Cannot refresh BHE credentials" in r.getMessage()
    ]
    assert len(failures) == 1
    assert expected in failures[0].getMessage()
    assert "openhound/bhe" in failures[0].getMessage()
    assert all(r.exc_info is None for r in caplog.records)
    assert "private-refresh-token" not in repr([r.__dict__ for r in caplog.records])
    assert managed_service.handoffs == []
    assert mock_bloodhound_api.app.state.collector_job_end_requests == []
    assert f"retrying next poll in {managed_service.interval} seconds" in caplog.text
    assert managed_service.jobs._pending_cloud_failure is None


@pytest.fixture
def stateful_managed_service(managed_service, mock_bloodhound_api):
    state = mock_bloodhound_api.app.state
    state.collector_job_stateful_claims = True
    job_a = state.collector_job_queue_response["data"]["jobs"][0]
    job_b = {**job_a, "id": "22222222-2222-2222-2222-222222222222"}
    state.collector_job_queue_response["data"]["jobs"].append(job_b)
    state.collector_job_lost_claim_responses = (
        bloodhound_enterprise.CLOUD_JOB_CLAIM_MAX_ATTEMPTS
    )
    return managed_service


@pytest.mark.parametrize("pending", ["claim", "start", "failure"])
def test_cloud_scheduler_reconciles_reserved_job_while_draining(
    stateful_managed_service, mock_bloodhound_api, monkeypatch, pending
):
    service = stateful_managed_service
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job_id = state.collector_job_claim_response["id"]
    service.status = service.jobs.status = SchedulerStatus()
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    completed = Future()
    completed.set_result(Result({}, job_id))
    monkeypatch.setattr(
        service.worker.executor, "submit", lambda *args, **kwargs: completed
    )

    method = {
        "claim": "claim_cloud_collector_job",
        "start": "start_cloud_collector_job",
        "failure": "end_cloud_collector_job",
    }[pending]
    if pending == "failure":
        state.collector_job_claim_response["secret_key_id"] = None
    original = getattr(service.client, method)
    attempts = []

    def flaky_request(*args, **kwargs):
        attempts.append(service.status.snapshot()["state"])
        if pending == "start":
            # Simulate BHE accepting start before the client loses the response.
            original(*args, **kwargs)
        if len(attempts) <= 2:
            raise requests.Timeout("Temporary response loss")
        if pending != "start":
            return original(*args, **kwargs)

    def begin_shutdown(seconds):
        assert seconds == service.interval
        service._exit_handler(scheduler_service.signal.SIGTERM, None)
        return True

    def wait_for_retry(seconds):
        assert seconds == service.interval
        assert attempts == ["busy", "draining"]
        assert service.status.snapshot()["occupied_slots"] == 1

    monkeypatch.setattr(service.client, method, flaky_request)
    monkeypatch.setattr(service.status, "wait_for_shutdown", begin_shutdown)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    monkeypatch.setattr(scheduler_service.time, "sleep", wait_for_retry)

    service.start()

    assert attempts == ["busy", "draining", "draining"]
    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_end_requests[0]["body"]["outcome"] == (
        "failed" if pending == "failure" else "succeeded"
    )
    assert len(state.collector_job_end_requests) == 1
    assert service.worker.future is None
    assert service.jobs._pending_cloud_claim is None
    assert service.jobs._pending_cloud_start is None
    assert service.jobs._pending_cloud_failure is None
    assert service.status.snapshot()["jobs"] == {}
    assert service.status.snapshot()["state"] == "draining"


@pytest.mark.parametrize(
    "pending,request_duration",
    [("claim", 0), ("start", 0), ("failure", 0), ("failure", 61)],
)
def test_cloud_scheduler_stops_reconciliation_at_drain_deadline(
    stateful_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    caplog,
    pending,
    request_duration,
):
    service = stateful_managed_service
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job_id = state.collector_job_claim_response["id"]
    service.status = service.jobs.status = SchedulerStatus()
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    service.interval = 25

    method = {
        "claim": "claim_cloud_collector_job",
        "start": "start_cloud_collector_job",
        "failure": "end_cloud_collector_job",
    }[pending]
    if pending == "failure":
        state.collector_job_claim_response["secret_key_id"] = None
    original = getattr(service.client, method)
    now = 0
    attempts = []
    waits = []
    shutdowns = []

    def lose_response(request_job_id, *args, **kwargs):
        nonlocal now
        assert request_job_id == job_id
        if args and args[0] == CloudCollectorJobOutcome.REQUEUE:
            return original(request_job_id, *args, **kwargs)
        if pending != "failure":
            original(request_job_id, *args, **kwargs)
        if service.status.draining:
            attempts.append(now)
            now += request_duration
        raise requests.Timeout("Temporary response loss")

    def wait(seconds):
        nonlocal now
        waits.append(seconds)
        now += seconds
        # Bound the test even against the original retry loop.
        assert now <= 60

    monkeypatch.setattr(service.client, method, lose_response)
    with pytest.raises(CloudJobProcessingError):
        service.jobs._poll_cloud_jobs()
    assert service.status.snapshot()["occupied_slots"] == 1
    service.status.draining = True
    clock = SimpleNamespace(monotonic=lambda: now, sleep=wait)
    monkeypatch.setattr(scheduler_service, "time", clock)
    monkeypatch.setattr(cloud_jobs, "time", clock)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    monkeypatch.setattr(service.worker, "close", lambda: shutdowns.append(now))

    service.start()

    assert attempts == ([0] if request_duration else [0, 25, 50])
    assert waits == ([] if request_duration else [25, 25, 5])
    assert shutdowns == [max(request_duration, 55)]
    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_end_requests == (
        [] if request_duration else [{"job_id": job_id, "body": {"outcome": "requeue"}}]
    )
    assert service.worker.executor.submitted == []
    assert service.jobs._pending_cloud_claim is None
    assert service.jobs._pending_cloud_start is None
    assert service.jobs._pending_cloud_failure is None
    assert service.status.snapshot()["jobs"] == {}
    warnings = [
        record for record in caplog.records if "shutdown deadline" in record.message
    ]
    assert len(warnings) == int(bool(request_duration))
    if request_duration:
        assert warnings[0].job_id == job_id
        assert "BHE state is unconfirmed" in warnings[0].message


def test_cloud_scheduler_does_not_claim_discovered_job_after_shutdown(
    managed_service, mock_bloodhound_api, monkeypatch
):
    service = managed_service
    service.status = service.jobs.status = SchedulerStatus()
    discover = service.jobs.check_cloud_collector_jobs

    def discover_while_stopping():
        job = discover()
        service._exit_handler(scheduler_service.signal.SIGTERM, None)
        return job

    monkeypatch.setattr(
        service.jobs, "check_cloud_collector_jobs", discover_while_stopping
    )
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)

    service.start()

    state = mock_bloodhound_api.app.state
    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_claim_requests == []
    assert service.status.snapshot()["jobs"] == {}


def test_committed_claim_with_lost_responses_is_reconciled_before_discovery(
    stateful_managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = stateful_managed_service
    state = mock_bloodhound_api.app.state
    job_id = state.collector_job_claim_response["id"]
    delays = []
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with caplog.at_level(logging.DEBUG), pytest.raises(CloudJobProcessingError):
        service.jobs._poll_cloud_jobs()

    assert state.collector_job_active_id == job_id
    assert service.jobs._pending_cloud_claim == job_id
    assert service.secret_requests == service.handoffs == []
    assert state.collector_job_end_requests == []
    assert delays == [bloodhound_enterprise.CLOUD_JOB_CLAIM_RETRY_DELAY_SECONDS] * 3

    # A fresh discovery would offer B, which this client cannot claim while
    # holding A. Recovery must use A's retained ID instead of this result.
    available = mock_bloodhound_api.get("/api/v2/collie-job-queue/available").json()
    assert [job["id"] for job in available["data"]["jobs"]] == [
        "22222222-2222-2222-2222-222222222222"
    ]
    discovery_count = len(state.collector_job_queue_requests)
    with caplog.at_level(logging.DEBUG):
        service._poll()
    assert service.jobs._pending_cloud_claim is None
    assert service.secret_requests == ["private-secret-reference"]
    (prepared,) = service.handoffs
    assert str(prepared.job.id) == job_id
    assert prepared.job.params == CLAIMED_PARAMS

    assert len(state.collector_job_queue_requests) == discovery_count
    assert state.collector_job_claim_requests == [{"job_id": job_id, "body": b""}] * 5
    assert state.collector_job_end_requests == []
    assert state.job_started is False
    assert "raw-provider-secret" not in caplog.text
    assert all("raw-provider-secret" not in repr(r.__dict__) for r in caplog.records)


@pytest.mark.parametrize("status", [404, 409])
def test_definitive_claim_rejection_clears_pending_id_without_credentials_or_end(
    stateful_managed_service, mock_bloodhound_api, monkeypatch, status
):
    service = stateful_managed_service
    state = mock_bloodhound_api.app.state
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", lambda seconds: None)
    with pytest.raises(CloudJobProcessingError):
        service.jobs._poll_cloud_jobs()

    state.collector_job_claim_statuses = [status]
    if status == 404:
        with pytest.raises(CloudJobProcessingError):
            service.jobs._poll_cloud_jobs()
    else:
        service._poll()

    assert service.jobs._pending_cloud_claim is None
    assert service.secret_requests == service.handoffs == []
    assert state.collector_job_end_requests == []
    assert len(state.collector_job_queue_requests) == 1

    # Once BHE confirms A is no longer claimable, the next poll can discover B.
    job_b = state.collector_job_queue_response["data"]["jobs"][1]
    state.collector_job_queue_response["data"]["jobs"] = [job_b]
    state.collector_job_claim_response["id"] = job_b["id"]
    state.collector_job_active_id = None
    service._poll()
    assert len(state.collector_job_queue_requests) == 2
    assert str(service.handoffs[0].job.id) == job_b["id"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("id", "22222222-2222-2222-2222-222222222222"),
        ("job_key", "other-collector"),
        ("status", "running"),
        ("claimed_by", None),
        ("claimed_at", None),
        ("claim_expires_at", None),
        ("claim_expires_at", "2020-01-01T00:00:00Z"),
        ("claim_expires_at", "2099-01-01T00:00:00"),
    ],
)
def test_unusable_claim_response_blocks_credentials_and_retains_id(
    managed_service, mock_bloodhound_api, field, value, caplog
):
    state = mock_bloodhound_api.app.state
    job_id = state.collector_job_claim_response["id"]
    state.collector_job_claim_response[field] = value
    with caplog.at_level(logging.DEBUG), pytest.raises(CloudJobProcessingError):
        managed_service.jobs._poll_cloud_jobs()

    assert managed_service.jobs._pending_cloud_claim == job_id
    assert managed_service.secret_requests == managed_service.handoffs == []
    assert state.collector_job_end_requests == []
    assert "Cloud Collection claim response does not confirm a usable claim." in caplog.text
    assert "Credential validation failed" not in caplog.text
    assert all(
        "private-secret-reference" not in repr(r.__dict__) for r in caplog.records
    )


def test_lease_expiring_during_secret_retrieval_blocks_handoff(
    managed_service, mock_bloodhound_api, monkeypatch
):
    state = mock_bloodhound_api.app.state
    expires_at = datetime.fromisoformat(
        state.collector_job_claim_response["claim_expires_at"]
    )
    clock = iter([expires_at - timedelta(seconds=1), expires_at + timedelta(seconds=1)])
    monkeypatch.setattr(
        cloud_jobs, "datetime", SimpleNamespace(now=lambda timezone: next(clock))
    )
    with pytest.raises(CloudJobProcessingError):
        managed_service.jobs._poll_cloud_jobs()

    assert (
        managed_service.jobs._pending_cloud_claim
        == state.collector_job_claim_response["id"]
    )
    assert managed_service.secret_requests == ["private-secret-reference"]
    assert managed_service.handoffs == []
    assert state.collector_job_end_requests == []


def test_malformed_committed_claim_response_keeps_id_until_reconciled(
    stateful_managed_service, mock_bloodhound_api, caplog
):
    service = stateful_managed_service
    state = mock_bloodhound_api.app.state
    job_id = state.collector_job_claim_response["id"]
    state.collector_job_lost_claim_responses = 0
    state.collector_job_claim_response["id"] = "raw-provider-secret"
    with caplog.at_level(logging.DEBUG), pytest.raises(CloudJobProcessingError):
        service.jobs._poll_cloud_jobs()

    assert state.collector_job_active_id == job_id
    assert service.jobs._pending_cloud_claim == job_id
    assert service.secret_requests == service.handoffs == []
    assert state.collector_job_end_requests == []
    assert "raw-provider-secret" not in caplog.text

    state.collector_job_claim_response["id"] = job_id
    service._poll()
    assert service.jobs._pending_cloud_claim is None
    assert len(state.collector_job_queue_requests) == 1
    assert len(service.handoffs) == 1
    assert str(service.handoffs[0].job.id) == job_id


def test_cloud_scheduler_skips_legacy_calls_without_collection_runtime(
    managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = managed_service
    state = mock_bloodhound_api.app.state
    service.jobs.cloud_job_runner = None
    state.management_operations = [_support_bundle_operation()]
    polls = []

    def next_poll(seconds):
        assert seconds == service.interval
        polls.append(seconds)
        if len(polls) == 2:
            service.exit = True

    monkeypatch.setattr(scheduler_service, "wait_for_shutdown", lambda delay, _: next_poll(delay))
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    with caplog.at_level(logging.DEBUG):
        service.start()

    assert len(polls) == 2
    assert state.management_available_requests == 0
    assert state.client_update_payload is None
    assert state.operation_started is False
    assert state.artifact_completed is False
    assert state.operation_end_payload is None
    assert (
        state.collector_job_queue_requests == state.collector_job_claim_requests == []
    )
    assert state.jobs_available_requests == state.jobs_current_requests == 0
    assert state.job_started is False
    assert service.handoffs == []
    assert (
        "Cloud Collection runtime is unavailable; retrying next poll." in caplog.text
    )


@pytest.mark.parametrize("pending", ["claim", "failure"])
def test_cloud_recovery_continues_without_legacy_management(
    managed_service, mock_bloodhound_api, pending
):
    service = managed_service
    jobs = service.jobs
    state = mock_bloodhound_api.app.state
    state.management_operations = [_support_bundle_operation()]
    job_id = state.collector_job_claim_response["id"]
    if pending == "claim":
        jobs._pending_cloud_claim = job_id
    else:
        jobs._pending_cloud_failure = job_id

    service._poll()

    assert state.management_available_requests == 0
    assert state.operation_started is False
    assert state.collector_job_queue_requests == []
    assert jobs._pending_cloud_claim is jobs._pending_cloud_failure is None
    assert state.managed_events == (
        ["claim", "retrieve", "start_handoff"] if pending == "claim" else ["end"]
    )

    service._poll()
    assert state.management_available_requests == 0
    assert state.operation_started is False
    assert len(state.collector_job_queue_requests) == 1


def test_support_bundle_tracebacks_preserve_aws_auth_context(
    mock_service, monkeypatch, caplog
):
    secret_reference = "private-bootstrap-secret-reference"
    provider_message = "private-aws-provider-message"

    def get_secret_value(*, SecretId):
        raise ClientError(
            {"Error": {"Code": "AccessDeniedException", "Message": provider_message}},
            "GetSecretValue",
        )

    credentials = AWSBHECredentials(
        secret_reference,
        AWSSecretsManager(SimpleNamespace(get_secret_value=get_secret_value)),
    )
    mock_service.client._credential_refresh = credentials.refresh

    def expired_token(self, **kwargs):
        raise BloodHoundHTTPError("API token expired", 401)

    monkeypatch.setattr(bloodhound.BloodHound, "request", expired_token)
    operation = ManagementOperation.model_validate(_support_bundle_operation())
    with caplog.at_level(logging.DEBUG), pytest.raises(SecretPermissionError) as raised:
        mock_service.jobs._send_support_bundle(operation)

    assert "Secrets Manager GetSecretValue" in caplog.text
    assert "AccessDeniedException" in caplog.text
    assert any(record.exc_info is not None for record in caplog.records)
    formatted_error = "".join(traceback.format_exception(raised.value))
    for context in (secret_reference, provider_message):
        assert context in caplog.text
        assert context in formatted_error


def test_cloud_worker_resolves_nested_configuration_before_pipeline(
    monkeypatch, caplog
):
    collector = SimpleNamespace(
        name="sample",
        dlt_source=SimpleNamespace(section="source", name="sample"),
        package_version="1.0.0",
        metadata=None,
    )
    observed_configuration = {}
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )

    def capture_pipeline(extension):
        observed_configuration.update(
            node_count=dlt.config.get("sources.source.sample.node_count", int),
            filters=dlt.config.get("sources.source.sample.filters", list),
            token=dlt.secrets.get("sources.source.sample.credentials.token", str),
        )
        return {"collect": []}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", capture_pipeline)

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        result = _subprocess_collect(
            "sample",
            "collector-job-123",
            {
                "sources": {
                    "source": {"sample": {"node_count": 4, "filters": ["one", "two"]}}
                }
            },
            {
                "sources": {
                    "source": {"sample": {"credentials": {"token": "secret-value"}}}
                }
            },
        )

    assert result.job_id == "collector-job-123"
    assert observed_configuration == {
        "node_count": 4,
        "filters": ["one", "two"],
        "token": "secret-value",
    }
    assert "secret-value" not in caplog.text


@pytest.mark.parametrize(
    "params,secrets,reason",
    [
        (
            {"private-key": "private-credential-value"},
            {},
            "flat configuration is not supported",
        ),
        (
            CLAIMED_PARAMS,
            {"private-key": "private-credential-value"},
            "flat configuration is not supported",
        ),
        (
            {},
            COLLECTOR_SECRETS,
            "must be a non-empty nested JSON object",
        ),
        (
            {
                "sources": {
                        "source": {"sample": {"node_count": "private-credential-value"}}
                }
            },
            {},
            "could not be resolved; check setting types and required fields",
        ),
        (
            CLAIMED_PARAMS,
            {
                "sources": {
                        "source": {"sample": {"node_count": "private-credential-value"}}
                }
            },
            "could not be resolved; check setting types and required fields",
        ),
    ],
    ids=[
        "flat-params",
        "flat-secrets",
        "empty-params",
        "params-resolution",
        "secrets-resolution",
    ],
)
def test_cloud_configuration_failure_is_logged_and_reported_with_the_same_reason(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    caplog,
    params,
    secrets,
    reason,
):
    monkeypatch.setattr(
        scheduler_worker.dataflow,
        "pipeline",
        lambda extension: {
            "node_count": dlt.config.get("sources.source.sample.node_count", int)
        },
    )
    with (
        caplog.at_level(logging.DEBUG),
        pytest.raises(CloudConfigurationError) as error,
    ):
        _subprocess_collect(
            "sample",
            "collector-job-123",
            params,
            secrets,
        )

    future = Future()
    future.set_exception(error.value)
    worker = mock_managed_service.worker
    worker.job_running = "collector-job-123"
    worker.future = future
    mock_managed_service.jobs._handle_completed_job("collector-job-123")

    (request,) = mock_bloodhound_api.app.state.collector_job_end_requests
    assert request["body"]["outcome"] == "failed"
    message = request["body"]["failure_message"]
    assert reason in message
    (record,) = [
        record
        for record in caplog.records
        if record.name == "openhound.scheduler.service"
        and record.levelno == logging.ERROR
        and record.getMessage().startswith(
            "Cloud Collection job collector-job-123 configuration"
        )
    ]
    assert record.getMessage() == (
        f"Cloud Collection job collector-job-123 configuration is invalid: {message}"
    )
    assert record.job_id == "collector-job-123"
    assert record.collector_extension == worker.collector_name
    assert record.exc_info is None
    assert worker.future is worker.job_running is None
    assert "private-key" not in caplog.text
    assert "private-credential-value" not in caplog.text
    assert all(
        "private-credential-value" not in repr(record.__dict__)
        for record in caplog.records
    )
    assert "private-credential-value" not in json.dumps(request)


def test_managed_worker_registers_real_sample_source_in_a_fresh_process(monkeypatch):
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__NODE_COUNT", "999")
    code = """
from pathlib import Path
from openhound.core.collect import Collector
from openhound.scheduler.worker import _subprocess_collect, dataflow

def inspect_source(self, source):
    return {"node_count": len(list(source.with_resources("computer")))}

Collector.run = inspect_source
def inspect_collection(extension):
    return extension.collector(output_path=Path("."), resources=["computer"])

dataflow.pipeline = inspect_collection
result = _subprocess_collect(
    "sample", "e0d43dbd-2cdf-4d68-9a81-2f95cd58a92f",
    {"sources": {"source": {"sample": {"node_count": 4}}}}, {}
)
assert result.results == {"node_count": 4}, result.results
result = _subprocess_collect(
    "sample", "second-job", {"sources": {"source": {"sample": {"node_count": 2}}}}, {}
)
assert result.results == {"node_count": 2}, result.results
import dlt
assert dlt.config.get("sources.source.sample.node_count", int) == 999
"""
    subprocess.run(
        [sys.executable, "-c", code], check=True, capture_output=True, timeout=30
    )


class FakeClock:
    def __init__(self, on_sleep=lambda now: None):
        self.now = 0
        self.on_sleep = on_sleep

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        assert seconds > 0
        self.now += seconds
        self.on_sleep(self.now)

    def install(self, monkeypatch):
        monkeypatch.setattr(scheduler_service, "time", self)
        monkeypatch.setattr(cloud_jobs, "time", self)

    def mock_bhe_time(self, state):
        started_at = datetime.now(UTC)
        state.collector_job_clock = lambda: started_at + timedelta(seconds=self.now)


def test_cloud_job_uses_shared_poll_loop_without_polling_for_new_jobs(
    mock_managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = mock_managed_service
    future = Future()
    submitted = []

    def submit(*args, **kwargs):
        assert mock_bloodhound_api.app.state.collector_job_start_requests == [
            ("collector-job-123", b"")
        ]
        submitted.append(args)
        return future

    clock = FakeClock()
    monkeypatch.setattr(service.worker.executor, "submit", submit)
    clock.install(monkeypatch)
    monkeypatch.setattr(
        service.jobs,
        "check_cloud_collector_jobs",
        lambda: pytest.fail("job polling must stop during Cloud Collection"),
    )

    def fail_standard_checkin(self):
        pytest.fail("Cloud Collection jobs must use the heartbeat endpoint")

    monkeypatch.setattr(
        service.client.__class__,
        "jobs_current",
        property(fail_standard_checkin),
    )

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        service.jobs.run_claimed_job(
            "collector-job-123", {"node_count": 4}, {"token": "secret-value"}
        )
        assert service.worker.job_running == "collector-job-123"
        for now, expected_heartbeats in (
            (0, 0),
            (299, 0),
            (300, 1),
            (599, 1),
            (600, 2),
        ):
            clock.now = now
            service._poll()
            assert (
                len(mock_bloodhound_api.app.state.collector_job_heartbeat_requests)
                == expected_heartbeats
            )
        future.set_result(Result(results={"collect": []}, job_id="collector-job-123"))
        clock.now = 630
        monkeypatch.setattr(service.jobs, "check_cloud_collector_jobs", lambda: None)
        service._poll()

    assert submitted[0][1:] == (
        "openhound-sample",
        "collector-job-123",
        {"node_count": 4},
        {"token": "secret-value"},
        True,
    )
    assert mock_bloodhound_api.app.state.collector_job_start_requests == [
        ("collector-job-123", b"")
    ]
    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == [
        ("collector-job-123", b""),
        ("collector-job-123", b""),
    ]
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": "collector-job-123", "body": {"outcome": "succeeded"}}
    ]
    assert service.worker.future is None
    assert service.worker.job_running is None
    assert "claimed successfully" not in caplog.text
    assert "started successfully" in caplog.text
    assert "heartbeat succeeded" in caplog.text
    assert "secret-value" not in caplog.text


def test_cloud_service_renews_a_running_lease_even_with_slow_polling(
    stateful_managed_service, mock_bloodhound_api, monkeypatch
):
    service = stateful_managed_service
    service.interval = 1000  # Longer than both the heartbeat interval and the mock TTL.
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job = state.collector_job_claim_response
    job_id = job["id"]
    sleeps = []

    def finish_on_second_heartbeat_deadline(now):
        sleeps.append(now)
        assert job["status"] == "running"
        assert datetime.fromisoformat(job["claim_expires_at"]) == (
            state.collector_job_clock()
            - timedelta(seconds=cloud_jobs.HEARTBEAT_INTERVAL)
            + state.collector_job_claim_ttl
        )
        if len(sleeps) == 2:
            service.worker.future.set_result(Result({}, job_id))
            service._exit_handler(15, None)

    clock = FakeClock(finish_on_second_heartbeat_deadline)
    monkeypatch.setattr(scheduler_service, "wait_for_shutdown", lambda delay, _: clock.sleep(delay))
    clock.mock_bhe_time(state)
    clock.install(monkeypatch)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)

    service.start()

    assert sleeps == [300, 600]
    assert datetime.fromisoformat(job["claim_expires_at"]) == (
        state.collector_job_clock() + state.collector_job_claim_ttl
    )
    assert state.collector_job_heartbeat_requests == [(job_id, b"")] * 2
    assert state.managed_events == [
        "claim",
        "retrieve",
        "heartbeat",
        "heartbeat",
        "end",
    ]
    assert len(state.collector_job_queue_requests) == 1


def test_cloud_heartbeat_refreshes_credentials_once_and_renews_the_lease(
    stateful_managed_service, mock_bloodhound_api, monkeypatch
):
    service = stateful_managed_service
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    state.collector_job_heartbeat_statuses = [401]
    job = state.collector_job_claim_response
    clock = FakeClock()
    clock.mock_bhe_time(state)
    clock.install(monkeypatch)
    refreshes = []

    def refresh():
        refreshes.append(clock.now)
        return BHECredentials(token_id="new-id", token_key="new-key")

    service.client._credential_refresh = refresh
    service._poll()
    future = service.worker.future
    old_expiry = datetime.fromisoformat(job["claim_expires_at"])
    clock.now = 300
    service._poll()

    assert refreshes == [300]
    assert state.collector_job_heartbeat_requests == [(job["id"], b"")] * 2
    assert state.collector_job_heartbeat_authorizations == [
        "bhesignature test-id",
        "bhesignature new-id",
    ]
    assert datetime.fromisoformat(job["claim_expires_at"]) == old_expiry + timedelta(
        seconds=300
    )
    assert service.worker.future is future and not future.done()
    assert service.jobs.next_heartbeat_at == 600


def test_cloud_start_failure_does_not_launch_worker(
    mock_managed_service, monkeypatch
):
    service = mock_managed_service
    monkeypatch.setattr(
        service.client,
        "start_cloud_collector_job",
        lambda job_id, **kwargs: (_ for _ in ()).throw(BloodHoundHTTPError("conflict", 409)),
    )
    monkeypatch.setattr(
        service.worker.executor,
        "submit",
        lambda *args: pytest.fail("worker must not launch after start failure"),
    )

    with pytest.raises(BloodHoundHTTPError) as error:
        service.jobs.run_claimed_job("collector-job-123", {}, {})

    assert error.value.code == 409
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


@pytest.mark.parametrize(
    ("job_id", "managed", "message"),
    [
        (123, True, "Cloud Collection job IDs must be strings"),
        ("collector-job-123", False, "Standard Collection job IDs must be integers"),
    ],
)
def test_job_handler_rejects_invalid_id_type_before_start(
    make_service, mock_bloodhound_api, job_id, managed, message
):
    service = make_service(managed=managed)
    with pytest.raises(TypeError, match=message):
        if managed:
            service.jobs.run_claimed_job(job_id, {}, {})
        else:
            service.jobs._start_job(SimpleNamespace(id=job_id))

    assert mock_bloodhound_api.app.state.collector_job_start_requests == []
    assert mock_bloodhound_api.app.state.job_started is False
    assert service.worker.executor.submitted == []
    assert service.worker.future is service.worker.job_running is None


def test_cloud_runtime_normalizes_uuid_at_entry(
    mock_managed_service, mock_bloodhound_api
):
    job_id = UUID("e0d43dbd-2cdf-4d68-9a81-2f95cd58a92f")

    mock_managed_service.jobs.run_claimed_job(job_id, {}, {})

    assert mock_bloodhound_api.app.state.collector_job_start_requests == [
        (str(job_id), b"")
    ]
    assert mock_managed_service.worker.job_running == str(job_id)
    args, _, _ = mock_managed_service.worker.executor.submitted[0]
    assert args[2] == str(job_id)


def test_claimed_job_cannot_start_while_another_job_runs(
    mock_managed_service, mock_bloodhound_api
):
    service = mock_managed_service
    service.jobs.run_claimed_job("first-job", {}, {})

    with pytest.raises(RuntimeError, match="Job first-job is already running"):
        service.jobs.run_claimed_job("collector-job-123", {}, {})

    assert mock_bloodhound_api.app.state.collector_job_start_requests == [
        ("first-job", b"")
    ]
    assert service.worker.job_running == "first-job"


def test_transient_cloud_heartbeat_failures_keep_collection_running(
    mock_managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    job_id = "collector-job-123"
    clock = FakeClock()
    clock.install(monkeypatch)
    state.collector_job_heartbeat_statuses = [
        requests.Timeout("raw-provider-secret"),
        503,
    ]

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        service.jobs.run_claimed_job(job_id, {}, {})
        future = service.worker.future
        for now, attempts in ((300, 1), (329, 1), (330, 2), (360, 3), (659, 3)):
            clock.now = now
            service._poll()
            assert service.worker.future is future
            assert state.collector_job_heartbeat_requests == [(job_id, b"")] * attempts
        future.set_result(Result(results={}, job_id=job_id))
        service._poll()

    assert state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "succeeded"}}
    ]
    assert caplog.text.count("heartbeat request failed") == 2
    assert "heartbeat succeeded" in caplog.text
    assert "raw-provider-secret" not in caplog.text


@pytest.mark.parametrize("during_shutdown", [False, True], ids=["poll", "shutdown"])
def test_cloud_heartbeat_claim_loss_stops_worker_without_reporting_outcome(
    stateful_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    during_shutdown,
):
    service = stateful_managed_service
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job_id = state.collector_job_claim_response["id"]
    future = Future()
    future.set_running_or_notify_cancel()
    events = []
    executor = service.worker.executor

    class Worker:
        pid = None

        def kill(self):
            events.append("kill")
            future.set_exception(BrokenProcessPool("worker killed"))

    executor._processes = {123: Worker()}

    monkeypatch.setattr(executor, "submit", lambda *args, **kwargs: future)

    def shutdown(*, wait, cancel_futures):
        assert wait is True
        assert cancel_futures is True
        events.append("join")

    monkeypatch.setattr(executor, "shutdown", shutdown)
    clock = FakeClock()
    clock.install(monkeypatch)

    service._poll()
    assert state.collector_job_active_id == job_id
    state.collector_job_active_id = None  # BHE cancelled the running claim.
    state.collector_job_queue_response = load_json(
        "collector_jobs_available_empty.json"
    )
    clock.now = 300
    if during_shutdown:
        service._shutdown()
    else:
        service._poll()
        service._poll()

    assert events == ["kill", "join"]
    assert future.cancelled() is False  # A running future cannot simply be cancelled.
    assert service.worker.executor is not executor
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert state.collector_job_end_requests == []
    assert state.managed_ingest_requests == []


def test_cloud_heartbeat_claim_loss_kills_a_real_running_process(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    executor = ProcessPoolExecutor(max_workers=1, max_tasks_per_child=1)
    original_submit = executor.submit
    service.worker.executor = executor
    monkeypatch.setattr(
        executor, "submit", lambda *args, **kwargs: original_submit(time.sleep, 60)
    )

    mock_bloodhound_api.app.state.collector_job_heartbeat_statuses = [404]
    try:
        service.jobs.run_claimed_job("collector-job-123", {}, {})
        future = service.worker.future
        deadline = time.monotonic() + 10
        while not future.running() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert future.running()
        workers = list(executor._processes.values())
        assert workers and all(worker.is_alive() for worker in workers)

        service.jobs.next_heartbeat_at = 0
        service._poll()

        assert all(not worker.is_alive() for worker in workers)
        assert future.done()
        assert service.worker.future is None
        assert service.worker.executor is not executor
        assert mock_bloodhound_api.app.state.collector_job_end_requests == []
    finally:
        for worker in list((executor._processes or {}).values()):
            worker.kill()
        executor.shutdown(wait=True, cancel_futures=True)
        service.worker.close()


def test_cloud_worker_failure_ends_job_failed(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    future = Future()
    future.set_exception(RuntimeError("worker error"))
    monkeypatch.setattr(
        service.worker.executor, "submit", lambda *args, **kwargs: future
    )

    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service._poll()

    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == []
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {
            "job_id": "collector-job-123",
            "body": {
                "outcome": "failed",
                "failure_message": "Unexpected error while running 'openhound-sample' collector",
            },
        }
    ]


@pytest.mark.parametrize(
    ("end_statuses", "heartbeat_statuses", "crosses_deadline", "expected_requests"),
    [
        ([200], [], True, ["end"]),
        ([500, 404], [200], True, ["end", "heartbeat", "end"]),
        ([500, 200], [200], True, ["end", "heartbeat", "end"]),
        ([500, 200], [], False, ["end", "end"]),
        ([404], [], True, ["end"]),
        ([500], [404], True, ["end", "heartbeat"]),
    ],
    ids=[
        "accepted",
        "end-lost",
        "renewed",
        "not-due",
        "end-not-found",
        "heartbeat-lost",
    ],
)
def test_cloud_reports_worker_crash_synchronously(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    end_statuses,
    heartbeat_statuses,
    crosses_deadline,
    expected_requests,
):
    service = mock_managed_service
    job_id = "collector-job-123"
    state = mock_bloodhound_api.app.state
    state.collector_job_end_statuses = end_statuses.copy()
    state.collector_job_heartbeat_statuses = heartbeat_statuses.copy()
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    executor = service.worker.executor
    events = []

    def shutdown(*, wait, cancel_futures):
        assert wait and cancel_futures
        events.append("shutdown")

    monkeypatch.setattr(executor, "shutdown", shutdown)
    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_exception(BrokenProcessPool("worker crashed"))

    def unexpected_background_request(*args):
        pytest.fail("/end must run synchronously")

    monkeypatch.setattr(cloud_jobs, "_upload_request", unexpected_background_request)
    send = requests.request

    def send_request(method, url, **kwargs):
        if url.endswith("/end"):
            assert service.worker.done
            assert events == ["shutdown"]
            assert kwargs["timeout"] == (10, 120)
            if crosses_deadline and not state.collector_job_end_requests:
                # The deadline passes while the first /end is in flight.
                clock.now += 2
        return send(method, url, **kwargs)

    monkeypatch.setattr(requests, "request", send_request)
    deadline = service.jobs.next_heartbeat_at
    if crosses_deadline:
        clock.now = deadline - 1
    service._poll()

    assert service.jobs.next_heartbeat_at is None
    assert service.worker.executor is not executor
    clock.now = deadline * 3
    service._poll()
    service._shutdown()

    assert state.managed_events == expected_requests
    assert state.collector_job_end_requests == [
        {
            "job_id": job_id,
            "body": {
                "outcome": "failed",
                "failure_message": "Collection worker for 'openhound-sample' was terminated abruptly",
            },
        }
    ] * expected_requests.count("end")
    assert not state.collector_job_end_statuses
    assert not state.collector_job_heartbeat_statuses
    assert state.collector_job_start_requests == [(job_id, b"")]


def test_shutdown_retries_unconfirmed_worker_failure(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    job_id = "collector-job-123"
    state = mock_bloodhound_api.app.state
    max_attempts = bloodhound_enterprise.CLOUD_JOB_END_MAX_ATTEMPTS
    state.collector_job_end_statuses = [500] * max_attempts
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_exception(BrokenProcessPool("worker crashed"))
    service._poll()

    assert state.managed_events == ["end"] * max_attempts
    assert state.collector_job_queue_requests == []
    assert service.worker.done
    assert service.worker.job_running == job_id

    assert service.jobs.next_heartbeat_at == 300
    clock.now = 1200
    service._shutdown()

    assert state.managed_events == ["end"] * max_attempts + ["heartbeat", "end"]
    assert state.collector_job_end_requests == [state.collector_job_end_requests[0]] * (
        max_attempts + 1
    )
    assert service.jobs.next_heartbeat_at is None


@pytest.mark.parametrize("failure_type", [RuntimeError, BrokenProcessPool])
@pytest.mark.parametrize("heartbeat_status", [200, 404])
def test_worker_failure_checks_due_claim_before_end(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    failure_type,
    heartbeat_status,
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service.worker.future.set_exception(failure_type("worker failed"))
    state.collector_job_heartbeat_statuses = [heartbeat_status]
    cancellations = []
    abort = service.worker.abort

    def cancel():
        cancellations.append(True)
        abort()

    monkeypatch.setattr(service.worker, "abort", cancel)
    clock.now = 300
    service._poll()

    assert state.managed_events == (
        ["heartbeat", "end"] if heartbeat_status == 200 else ["heartbeat"]
    )
    assert cancellations == ([] if heartbeat_status == 200 else [True])
    if heartbeat_status == 200:
        assert state.collector_job_end_requests[0]["body"]["outcome"] == "failed"
    assert service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


def test_worker_failure_can_end_after_inconclusive_heartbeat(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    state.collector_job_heartbeat_statuses = [503]
    clock.now = 300
    service._poll()
    assert service.jobs.next_heartbeat_at == 330
    service.worker.future.set_exception(RuntimeError("worker failed"))
    refreshes = []

    def refresh():
        refreshes.append(True)
        return BHECredentials("new-key", "new-id")

    service.client._credential_refresh = refresh
    state.collector_job_end_statuses = [401, 200]
    service._poll()
    assert state.managed_events == ["heartbeat", "end", "end"]
    assert refreshes == [True]
    assert service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


@pytest.mark.parametrize("heartbeat_status", [200, 404])
def test_worker_failure_checks_due_claim_before_end_authentication_replay(
    mock_managed_service, mock_bloodhound_api, monkeypatch, heartbeat_status
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service.worker.future.set_exception(BrokenProcessPool("worker failed"))
    state.collector_job_end_statuses = [401, 200]
    state.collector_job_heartbeat_statuses = [heartbeat_status]
    send = requests.request

    def send_request(method, url, **kwargs):
        response = send(method, url, **kwargs)
        if url.endswith("/end"):
            clock.now = 300
        return response

    def refresh():
        state.managed_events.append("refresh")
        return BHECredentials("new-key", "new-id")

    monkeypatch.setattr(requests, "request", send_request)
    service.client._credential_refresh = refresh
    clock.now = 299
    service._poll()

    assert state.managed_events == (
        ["end", "heartbeat", "refresh", "end"]
        if heartbeat_status == 200
        else ["end", "heartbeat"]
    )
    assert service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


def test_heartbeat_cadence_uses_attempt_start_with_request_latency(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    heartbeat = service.client.heartbeat_cloud_collector_job
    starts = []

    def slow_heartbeat(job, **kwargs):
        starts.append(clock.now)
        heartbeat(job, **kwargs)
        clock.now += 7

    monkeypatch.setattr(service.client, "heartbeat_cloud_collector_job", slow_heartbeat)
    for now in (300, 600, 900):
        clock.now = now
        service._poll()
        assert service.jobs.next_heartbeat_at == now + 300
        assert service.jobs._heartbeat_delay(1000) == 293
    assert starts == [300, 600, 900]


def test_claim_loss_during_heartbeat_refresh_is_not_treated_as_transient(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    state.collector_job_heartbeat_statuses = [401]

    def claim_lost():
        service.jobs._claim_lost = True
        raise cloud_jobs._CloudClaimLost

    service.client._credential_refresh = claim_lost
    clock.now = 300
    service._poll()
    assert service.worker.job_running is None
    assert state.managed_events == ["heartbeat"]
    assert service.jobs.next_heartbeat_at is None


def test_failed_due_heartbeat_allows_upload_refresh(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    graph = output / "graph.json"
    graph.write_text(Graph(graph={}).model_dump_json())
    result = Result({}, job_id, output, [graph])
    service.worker.future.set_result(result)
    state = mock_bloodhound_api.app.state
    state.managed_ingest_statuses = [401]
    state.collector_job_heartbeat_statuses = [503]
    service.client._credential_refresh = lambda: BHECredentials("new-key", "new-id")
    send = requests.request

    def upload_at_deadline(method, url, **kwargs):
        response = send(method, url, **kwargs)
        if url.endswith("/ingest"):
            clock.now = 300
        return response

    monkeypatch.setattr(requests, "request", upload_at_deadline)
    clock.now = 299
    service._poll()
    assert result.uploaded_files == 1
    assert state.managed_events == ["ingest", "heartbeat", "ingest", "end"]
    assert not output.exists()
    assert service.worker.job_running is None


@pytest.mark.parametrize("draining", [False, True])
def test_local_completion_failure_keeps_heartbeat_retry_scheduled(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path, draining
):
    service = mock_managed_service
    clock = FakeClock()
    clock.install(monkeypatch)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    file = output / "part.json"
    file.touch()
    service.worker.future.set_result(Result({}, job_id, output, [file]))
    state = mock_bloodhound_api.app.state
    state.collector_job_heartbeat_statuses = [503, 404]
    original_open = Path.open

    def unreadable(path, *args, **kwargs):
        if path == file:
            clock.now = max(300, clock.now)
            raise PermissionError
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", unreadable)
    clock.now = 299
    service.exit = draining
    poll = service.jobs.drain_once if draining else service.jobs.poll
    assert poll(300) == 30
    clock.now = 301
    assert poll(300) == 29
    clock.now = 330
    poll(300)
    assert state.managed_events == ["heartbeat", "heartbeat"]
    assert not output.exists()
    assert service.worker.job_running is None


@pytest.mark.parametrize("status", [200, 401, 503])
def test_shutdown_during_synchronous_end_cannot_restart_the_budget(
    mock_managed_service, mock_bloodhound_api, monkeypatch, status
):
    service = mock_managed_service
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service.worker.future.set_result(Result({}, "collector-job-123"))
    state = mock_bloodhound_api.app.state
    state.collector_job_end_statuses = [status]
    send = requests.request

    def slow_end(method, url, **kwargs):
        if url.endswith("/end"):
            service._exit_handler(signal.SIGTERM, None)
            clock.now += 61
        return send(method, url, **kwargs)

    monkeypatch.setattr(requests, "request", slow_end)
    service.client._credential_refresh = lambda: pytest.fail("late refresh")
    service._poll()
    service._shutdown(after_poll=True)
    assert state.managed_events == ["end"]
    assert not state.collector_job_queue_requests
    assert service.worker.job_running is None


def test_accepted_end_is_not_resent_after_local_release_failure(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "collector-job-123"
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    result = Result({}, job_id, output)
    service.worker.future.set_result(result)
    clock.now = 299

    def fail_release(completed):
        assert completed is result
        clock.now = 300
        raise PermissionError("cleanup failed")

    with monkeypatch.context() as patch:
        patch.setattr(service.worker, "release", fail_release)
        assert service._poll() == service.interval
    monkeypatch.setattr(service.worker, "completed_result", lambda: pytest.fail("only retry cleanup"))
    service._poll()
    assert mock_bloodhound_api.app.state.managed_events == ["end"]
    assert service.worker.job_running is None
    assert not output.exists()


def test_shutdown_keeps_heartbeating_until_cloud_worker_finishes(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    service.interval = 300
    future = Future()

    def finish_worker(now):
        if now >= 330 and not future.done():
            future.set_result(Result(results={}, job_id="collector-job-123"))

    clock = FakeClock(finish_worker)
    monkeypatch.setattr(
        service.worker.executor, "submit", lambda *args, **kwargs: future
    )
    clock.install(monkeypatch)

    service.jobs.run_claimed_job("collector-job-123", {}, {})
    clock.now = 299
    service._shutdown()

    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == [
        ("collector-job-123", b""),
    ]
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": "collector-job-123", "body": {"outcome": "succeeded"}}
    ]
    assert service.worker.future is None


@pytest.mark.parametrize(
    "failure_phase", ["upload", "success_report", "failure_report"]
)
def test_cloud_shutdown_retries_completion_and_renews_claim(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    tmp_path,
    caplog,
    failure_phase,
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    service.interval = 30
    service.jobs.next_heartbeat_at = 30
    clock = FakeClock()
    clock.install(monkeypatch)
    uploads = []
    ends = []
    original_end = service.client.end_cloud_collector_job

    def upload(job, data, **kwargs):
        assert job == job_id
        uploads.append(data.read())
        if len(uploads) == 2:
            if failure_phase == "upload":
                raise requests.Timeout("sensitive-response-body")
            if failure_phase == "failure_report":
                raise BloodHoundHTTPError("sensitive-response-body", 415)

    def end(job, outcome, **kwargs):
        ends.append(outcome)
        if failure_phase != "upload" and len(ends) == 1:
            raise BloodHoundHTTPError("sensitive-response-body", 500)
        return original_end(job, outcome, **kwargs)

    def check_retry_state(now):
        assert now == 30
        assert service.worker.future is future
        assert service.worker.job_running == job_id
        assert result.uploaded_files == (2 if failure_phase == "success_report" else 1)
        assert output.exists()
        assert mock_bloodhound_api.app.state.collector_job_end_requests == []

    clock.on_sleep = check_retry_state
    monkeypatch.setattr(service.client, "upload_cloud_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_cloud_collector_job", end)

    service._shutdown()

    expected_outcome = (
        CloudCollectorJobOutcome.FAILED
        if failure_phase == "failure_report"
        else CloudCollectorJobOutcome.SUCCEEDED
    )
    assert uploads == [b"file-0", b"file-1"] + (
        [b"file-1"] if failure_phase == "upload" else []
    )
    assert ends == [expected_outcome] * (1 if failure_phase == "upload" else 2)
    body = {"outcome": expected_outcome.value}
    if failure_phase == "failure_report":
        body["failure_message"] = "Collector data upload rejected (HTTP 415)"
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": job_id, "body": body}
    ]
    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == [
        (job_id, b"")
    ]
    assert mock_bloodhound_api.app.state.job_ended is False
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()
    assert "sensitive-response-body" not in caplog.text


def test_cloud_completion_fails_job_when_remaining_staged_file_disappears(
    mock_managed_service, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    uploads = []
    ends = []

    def upload(job, data, **kwargs):
        assert job == job_id
        uploads.append(data.read())
        # Lose the remaining file after the first upload has been accepted.
        files[1].unlink()

    def end(job, outcome, **kwargs):
        ends.append((job, outcome, kwargs))

    monkeypatch.setattr(service.client, "upload_cloud_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_cloud_collector_job", end)

    service._poll()
    service._poll()

    assert uploads == [b"file-0"]
    assert len(ends) == 1, (
        "Missing staged data must fail the job instead of retrying forever"
    )
    assert ends[0][:2] == (job_id, CloudCollectorJobOutcome.FAILED)
    assert ends[0][2]["failure_message"]
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()


@pytest.mark.parametrize("next_request", ["next-file", "end", "retry-upload"])
def test_cloud_checks_heartbeat_before_sending_more_results_or_ending(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path, next_request
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "output"
    output.mkdir()
    files = [output / "first.json"]
    if next_request != "end":
        files.append(output / "second.json")
    for path in files:
        path.write_text(Graph(graph={}).model_dump_json())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    service.worker.future.set_result(result)

    state = mock_bloodhound_api.app.state
    state.collector_job_heartbeat_statuses = [404]
    sent = 2 if next_request == "retry-upload" else 1
    if next_request == "retry-upload":
        state.managed_ingest_statuses = [202, 503]
    original_upload = service.client.upload_cloud_collector_job_data

    def upload(job, data, **kwargs):
        try:
            original_upload(job, data, **kwargs)
        finally:
            if len(state.managed_ingest_requests) == sent:
                clock.now = 300

    monkeypatch.setattr(service.client, "upload_cloud_collector_job_data", upload)
    service._poll()
    service._poll()

    assert state.managed_events == ["ingest"] * sent + ["heartbeat"]
    assert state.managed_ingest_requests == [job_id] * sent
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert result.uploaded_files == 1
    assert state.collector_job_end_requests == []
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None
    assert not output.exists()


@pytest.mark.parametrize("submission_error", [RuntimeError, BrokenProcessPool])
@pytest.mark.parametrize(
    "resolution", ["renewed", "claim-lost", "end-gone", "drain-before-renewal"]
)
def test_failed_start_retains_report_after_inconclusive_heartbeat(
    managed_service, mock_bloodhound_api, monkeypatch, submission_error, resolution
):
    service = managed_service
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    status = SchedulerStatus()
    service.jobs.status = status
    state = mock_bloodhound_api.app.state
    job_id = state.collector_job_claim_response["id"]
    state.collector_job_end_statuses = [503] * bloodhound_enterprise.CLOUD_JOB_END_MAX_ATTEMPTS
    state.collector_job_heartbeat_statuses = [503]
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    def fail_submit(*args, **kwargs):
        clock.now = 299
        raise submission_error("raw-provider-secret")

    monkeypatch.setattr(service.worker.executor, "submit", fail_submit)
    service._poll()

    assert service.worker.job_running is service.worker.future is None
    assert service.jobs._pending_cloud_failure == job_id
    assert service.jobs.next_heartbeat_at == 331
    assert status.snapshot()["occupied_slots"] == 1
    initial = ["claim", "retrieve", "end", "heartbeat", "end", "end", "end"]
    assert state.managed_events == initial
    assert len(state.collector_job_queue_requests) == 1
    assert len(state.collector_job_claim_requests) == 1

    if resolution == "drain-before-renewal":
        state.collector_job_heartbeat_statuses = [503]
        service.interval = 300
        service._shutdown(after_poll=True)
        assert clock.now == 331
        assert state.managed_events == initial + ["heartbeat", "end"]
    else:
        clock.now = 331
        state.collector_job_heartbeat_statuses = [
            404 if resolution == "claim-lost" else 200
        ]
        state.collector_job_end_statuses = [404 if resolution == "end-gone" else 200]
        service._poll()
        expected = initial + ["heartbeat"]
        if resolution != "claim-lost":
            expected.append("end")
        assert state.managed_events == expected

    failure = "Failed to start collector 'openhound-sample'"
    if submission_error is BrokenProcessPool:
        failure += ": worker pool was broken"
    assert all(
        request["body"] == {"outcome": "failed", "failure_message": failure}
        for request in state.collector_job_end_requests
    )
    assert len(state.collector_job_start_requests) == 1
    assert len(state.collector_job_queue_requests) == 1
    assert state.managed_ingest_requests == []
    assert service.jobs._pending_cloud_failure is None
    assert service.jobs.next_heartbeat_at is None
    assert not service.jobs._claim_lost
    assert status.snapshot()["occupied_slots"] == 0


@pytest.mark.parametrize(
    ("heartbeat_status", "launch_failed"),
    [(200, False), (404, False), (200, True), (404, True)],
)
def test_cloud_end_retry_checks_for_due_heartbeat_before_sending(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    heartbeat_status,
    launch_failed,
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state
    state.collector_job_end_statuses = [503]
    state.collector_job_heartbeat_statuses = [heartbeat_status]
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    def fail_submit(*args, **kwargs):
        clock.now = 299
        raise RuntimeError("raw-provider-secret")

    if launch_failed:
        monkeypatch.setattr(service.worker.executor, "submit", fail_submit)
        with pytest.raises(RuntimeError, match="raw-provider-secret"):
            service.jobs.run_claimed_job(job_id, {}, {})
    else:
        service.jobs.run_claimed_job(job_id, {}, {})
        service.worker.future.set_result(Result({}, job_id))
        clock.now = 299
        service._poll()

    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    if heartbeat_status == 200:
        assert state.managed_events == ["end", "heartbeat", "end"]
    else:
        assert state.managed_events == ["end", "heartbeat"]
    if launch_failed:
        assert state.collector_job_end_requests[-1]["body"] == {
            "outcome": "failed",
            "failure_message": "Failed to start collector 'openhound-sample'",
        }
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


@pytest.mark.parametrize(
    "heartbeat_status", [200, 404, 503], ids=["renew", "lost", "temporary-failure"]
)
def test_cloud_heartbeats_while_ingest_is_in_flight(
    make_service, mock_bloodhound_api, monkeypatch, tmp_path, heartbeat_status
):
    service = make_service(managed=True, mock_delivery=False)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state
    claim_lost = heartbeat_status == 404

    def unexpected_retry(now):
        pytest.fail(
            "Expected the request to finish or be cancelled during the first drain"
        )

    clock = FakeClock(unexpected_retry)
    clock.install(monkeypatch)
    state.collector_job_heartbeat_statuses = [heartbeat_status]
    output = tmp_path / "output"
    output.mkdir()
    files = [output / "first.json", output / "second.json"]
    graph = Graph(graph={}).model_dump_json()
    for path in files:
        path.write_text(graph)
    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_result(Result({}, job_id, output, files))

    started_requests = Queue()
    response_ready = Event()
    sent_requests = []

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            sent_requests.append((self.path, body, self.headers["Authorization"]))
            started_requests.put(None)
            if not response_ready.wait(timeout=15):
                return
            self.send_response(202)
            self.end_headers()

    original_wait = cloud_jobs.wait
    waiting_for_heartbeat = False

    def wait_for_request(handles, timeout):
        nonlocal waiting_for_heartbeat
        if len(handles) > 1:
            # Allow the child to request dispatch before waiting for HTTP traffic.
            return original_wait(handles, timeout=10)
        if waiting_for_heartbeat:
            assert state.collector_job_heartbeat_requests == [(job_id, b"")]
            response_ready.set()
            if heartbeat_status == 503:
                clock.now = 330
            waiting_for_heartbeat = False
        else:
            started_requests.get(timeout=10)
            if not response_ready.is_set():
                assert timeout <= 1
                clock.now = 300
                waiting_for_heartbeat = True
                return []
        ready = original_wait(handles, timeout=10)
        assert ready
        return ready

    monkeypatch.setattr(cloud_jobs, "wait", wait_for_request)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        service.client.base_uri = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            clock.now = 299
            service._shutdown()
            assert response_ready.is_set() is not claim_lost
        finally:
            response_ready.set()
            server.shutdown()
            thread.join()

    assert state.collector_job_heartbeat_requests == [(job_id, b"")] * (
        2 if heartbeat_status == 503 else 1
    )
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()
    assert sent_requests == [
        (
            f"/api/v2/collie-job-queue/{job_id}/ingest",
            graph.encode(),
            "bhesignature test-id",
        )
    ] * (1 if claim_lost else 2)
    assert state.collector_job_end_requests == (
        [] if claim_lost else [{"job_id": job_id, "body": {"outcome": "succeeded"}}]
    )


@pytest.mark.parametrize("heartbeat", ["lost", "outage", "rotated"])
def test_spawned_upload_checks_signed_credentials_at_dispatch(
    make_service, monkeypatch, tmp_path, heartbeat
):
    service = make_service(managed=True, mock_delivery=False)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.next_heartbeat_at = 300
    context = cloud_jobs.multiprocessing.get_context("spawn")
    signing_finished, resume_dispatch = context.Event(), context.Event()
    client = PausedUploadClient("test-key", "test-id")
    client.signing_finished = signing_finished
    client.resume_dispatch = resume_dispatch
    path = tmp_path / "graph.json"
    path.write_bytes(b"graph")
    received, heartbeats, snapshots = [], [], []
    original_wait = cloud_jobs.wait

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(
                (
                    self.headers["Authorization"],
                    self.rfile.read(int(self.headers["Content-Length"])),
                )
            )
            self.send_response(401 if heartbeat == "rotated" and len(received) == 1 else 202)
            self.end_headers()

    def renew(job, **kwargs):
        heartbeats.append(clock.now)
        assert not received
        resume_dispatch.set()
        if heartbeat == "outage":
            raise requests.ConnectionError("temporary failure")
        if heartbeat == "lost":
            raise BloodHoundHTTPError("claim lost", 404)
        service.client.token_key, service.client.token_id = "rotated-key", "rotated-id"

    def wait(handles, timeout):
        if not heartbeats:
            assert signing_finished.wait(10)
            clock.now = 300
            return []
        ready = original_wait(handles, timeout=10)
        assert ready
        return ready

    monkeypatch.setattr(service.client, "heartbeat_cloud_collector_job", renew)
    service.client._credential_refresh = lambda: BHECredentials("fresh-key", "fresh-id")
    monkeypatch.setattr(cloud_jobs, "wait", wait)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        client.base_uri = f"http://127.0.0.1:{server.server_port}"

        def prepare():
            snapshot = (
                client
                if not snapshots
                else bloodhound.BloodHound(
                    service.client.token_key, service.client.token_id, client.base_uri
                )
            )
            snapshots.append(snapshot.token_id)
            return bloodhound_enterprise.CollectorJobRequest(
                snapshot, f"/api/v2/collie-job-queue/{job_id}/ingest", (10, 120)
            )
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with path.open("rb") as body:
                if heartbeat == "lost":
                    with pytest.raises(cloud_jobs._CloudClaimLost):
                        service.jobs._run_upload_attempt(job_id, prepare, body)
                else:
                    service.jobs._run_upload_attempt(job_id, prepare, body)
        finally:
            resume_dispatch.set()
            server.shutdown()
            thread.join()

    assert heartbeats == [300]
    if heartbeat == "rotated":
        assert snapshots == ["test-id", "rotated-id", "fresh-id"]
        assert received == [
            ("bhesignature rotated-id", b"graph"),
            ("bhesignature fresh-id", b"graph"),
        ]
    else:
        assert received == ([] if heartbeat == "lost" else [("bhesignature test-id", b"graph")])


@pytest.mark.parametrize(
    ("response_first", "claim_lost"),
    [(False, False), (False, True), (True, False), (True, True), (None, True), (None, False)],
    ids=[
        "heartbeat-valid",
        "heartbeat-lost",
        "response-valid",
        "response-lost",
        "blocked",
        "shutdown-blocked",
    ],
)
def test_upload_401_deadline_is_checked_before_refresh(
    make_service, mock_bloodhound_api, monkeypatch, tmp_path, response_first, claim_lost
):
    service = make_service(managed=True, mock_delivery=False)
    monkeypatch.setattr(service.jobs, "check_cloud_collector_jobs", lambda: None)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state
    shutdown_blocked = response_first is None and not claim_lost
    state.collector_job_heartbeat_statuses = [404 if claim_lost else 200]
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"graph-{index}".encode())
    result = Result({}, job_id, output, files)
    service.worker.future.set_result(result)
    started, release, disconnected = Event(), Event(), Event()
    events, streams, processes = [], [], []
    original_wait = cloud_jobs.wait
    original_request = requests.request
    original_open = Path.open
    original_process = cloud_jobs.multiprocessing.get_context("spawn").Process

    def refresh():
        events.append("refresh")
        return BHECredentials(token_id="new-id", token_key="new-key")

    service.client._credential_refresh = refresh

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            first = not started.is_set()
            key = b"test-key" if first else b"new-key"
            # Verify the actual signed body, not just the Authorization label.
            digest = hmac.digest(key, f"POST{self.path}".encode(), "sha256")
            digest = hmac.digest(
                digest, self.headers["RequestDate"][:13].encode(), "sha256"
            )
            assert (
                self.headers["Signature"]
                == base64.b64encode(hmac.digest(digest, body, "sha256")).decode()
            )
            events.append("ingest")
            if first:
                started.set()
                if response_first is None:
                    # Never send a response: only client cancellation may close it.
                    self.connection.settimeout(10)
                    if self.rfile.read(1) == b"":
                        disconnected.set()
                    return
                assert release.wait(10)
            self.send_response(401 if first else 202)
            self.end_headers()

    def request(method, url, **kwargs):
        endpoint = urlsplit(url).path.rsplit("/", 1)[-1]
        events.append(endpoint)
        response = original_request(method, url, **kwargs)
        if endpoint == "heartbeat":
            release.set()
        return response

    def wait(handles, timeout):
        if len(handles) > 1:
            return original_wait(handles, timeout=10)
        if "heartbeat" in events:
            ready = original_wait(handles, timeout=10)
            assert ready
            return ready
        assert started.wait(10)
        if shutdown_blocked:
            if not service.exit:
                service._exit_handler(signal.SIGTERM, None)
            assert 0 < timeout <= 1
            clock.now += timeout
            return []
        clock.now = 300
        if response_first:
            release.set()
            ready = original_wait(handles, timeout=10)
            assert ready
            return ready
        return []

    def open_file(path, *args, **kwargs):
        stream = original_open(path, *args, **kwargs)
        if path in files:
            streams.append(stream)
        return stream

    def process(*args, **kwargs):
        child = original_process(*args, **kwargs)
        processes.append(child)
        return child

    remove_output = scheduler_worker.shutil.rmtree

    def cleanup(path, *args, **kwargs):
        if path == output:
            assert streams and all(stream.closed for stream in streams)
            assert all(child._closed for child in processes)
            if response_first is None:
                assert disconnected.wait(5), (
                    "blocked socket was not closed by cancellation"
                )
        return remove_output(path, *args, **kwargs)

    monkeypatch.setattr(cloud_jobs, "wait", wait)
    monkeypatch.setattr(requests, "request", request)
    monkeypatch.setattr(Path, "open", open_file)
    monkeypatch.setattr(
        cloud_jobs.multiprocessing.get_context("spawn"), "Process", process
    )
    monkeypatch.setattr(scheduler_worker.shutil, "rmtree", cleanup)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        service.client.base_uri = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            service._poll()
            if shutdown_blocked:
                service._shutdown(after_poll=True)
        finally:
            release.set()
            server.shutdown()
            thread.join()
    expected = ["ingest", "heartbeat"]
    if shutdown_blocked:
        assert 55 <= clock.now < 60
        assert state.collector_job_end_requests == [
            {"job_id": job_id, "body": {"outcome": "requeue"}}
        ]
        expected = ["ingest", "end"]
    elif not claim_lost:
        expected += ["refresh", "ingest", "ingest", "end"]
    assert events == expected
    assert result.uploaded_files == (0 if claim_lost or shutdown_blocked else 2)
    assert service.worker.job_running is None
    assert not output.exists()


@pytest.mark.skipif(not hasattr(signal, "pthread_sigmask"), reason="POSIX signals")
@pytest.mark.parametrize("during_startup", [False, True])
def test_sigint_preserves_upload_and_scheduler_owned_drain(
    make_service, monkeypatch, tmp_path, during_startup
):
    import multiprocessing.util

    service = make_service(managed=True, mock_delivery=False)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    files = [output / f"{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"graph-{index}".encode())
    result = Result({}, job_id, output, files)
    service.worker.future.set_result(result)
    children, bodies = [], []
    started, release = Event(), Event()
    spawn = multiprocessing.util.spawnv_passfds
    original_wait = cloud_jobs.wait

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
            if len(bodies) == 1 and not during_startup:
                started.set()
                assert release.wait(10)
            self.send_response(202)
            self.end_headers()

    def spawn_child(executable, args, fds):
        pid = spawn(executable, args, fds)
        if any(b"spawn_main" in os.fsencode(arg) for arg in args):
            children.append(pid)
            if during_startup and len(children) == 1:
                assert signal.SIGINT in signal.pthread_sigmask(signal.SIG_BLOCK, set())
                # The child has not received its target over the spawn pipe yet.
                os.kill(pid, signal.SIGINT)
                signal.raise_signal(signal.SIGINT)
        return pid

    def wait(handles, timeout):
        if len(handles) > 1:
            return original_wait(handles, timeout=10)
        if not during_startup and not service.exit:
            assert started.wait(10)
            os.kill(children[0], signal.SIGINT)
            signal.raise_signal(signal.SIGINT)
            assert not original_wait(handles, timeout=0.1)
            release.set()
        ready = original_wait(handles, timeout=10)
        assert ready
        return ready

    previous_handler = signal.signal(signal.SIGINT, service._exit_handler)
    monkeypatch.setattr(multiprocessing.util, "spawnv_passfds", spawn_child)
    monkeypatch.setattr(cloud_jobs, "wait", wait)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        service.client.base_uri = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            service._poll()
            service._shutdown()
        finally:
            signal.signal(signal.SIGINT, previous_handler)
            release.set()
            server.shutdown()
            thread.join()
    assert service.exit
    assert bodies == [b"graph-0", b"graph-1"]
    assert len(children) == 2  # No retry process, and /end is synchronous.
    assert result.uploaded_files == 2


def test_cloud_shutdown_stops_retrying_upload_and_requeues_within_budget(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    service.interval = 30
    service.jobs.next_heartbeat_at = 30
    clock = FakeClock()
    clock.install(monkeypatch)
    uploads = []
    heartbeats = []
    retry_times = []
    original_heartbeat = service.client.heartbeat_cloud_collector_job

    def upload(job, data, **kwargs):
        assert job == job_id
        content = data.read()
        uploads.append((clock.now, content))
        if content == b"file-1":
            raise BloodHoundHTTPError("temporary outage", 503)

    def heartbeat(job, **kwargs):
        heartbeats.append(clock.now)
        return original_heartbeat(job, **kwargs)

    def check_retry_state(now):
        assert now < 60
        retry_times.append(now)
        assert service.worker.future is future
        assert service.worker.job_running == job_id
        assert result.uploaded_files == 1
        assert output.exists()
        assert mock_bloodhound_api.app.state.collector_job_end_requests == []

    clock.on_sleep = check_retry_state
    monkeypatch.setattr(service.client, "upload_cloud_collector_job_data", upload)
    monkeypatch.setattr(service.client, "heartbeat_cloud_collector_job", heartbeat)

    service._shutdown()

    assert retry_times == [30, 55]
    assert uploads == [(0, b"file-0"), (0, b"file-1"), (30, b"file-1")]
    assert heartbeats == [30]
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "requeue"}}
    ]
    assert result.uploaded_files == 1
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()


def test_cloud_shutdown_cleans_staged_output_when_heartbeat_loses_claim(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    data_file = tmp_path / "output" / "graph.json"
    data_file.parent.mkdir()
    data_file.write_bytes(b"graph")
    future = Future()
    future.set_result(
        Result(
            results={},
            job_id=job_id,
            output_path=data_file.parent,
            data_files=[data_file],
        )
    )
    service.worker.job_running = job_id
    service.worker.future = future
    service.jobs.next_heartbeat_at = 0
    FakeClock().install(monkeypatch)

    def unexpected_upload(*args, **kwargs):
        raise AssertionError("A lost claim must not upload data")

    mock_bloodhound_api.app.state.collector_job_heartbeat_statuses = [404]
    monkeypatch.setattr(
        service.client, "upload_cloud_collector_job_data", unexpected_upload
    )
    service._shutdown()

    assert service.worker.future is service.worker.job_running is None
    assert not data_file.parent.exists()
    assert mock_bloodhound_api.app.state.collector_job_end_requests == []


@pytest.mark.parametrize("end_fails", [False, True])
def test_standard_shutdown_waits_for_worker_and_attempts_completion_once(
    mock_service, mock_bloodhound_api, monkeypatch, end_fails
):
    future = Future()
    mock_service.worker.job_running = 123
    mock_service.worker.future = future
    ends = []
    original_end = mock_service.client.end_job

    def finish_worker(now):
        assert now == mock_service.interval
        future.set_result(Result(results={}, job_id=123))

    clock = FakeClock(finish_worker)
    monkeypatch.setattr(scheduler_service, "time", clock)

    def end(status, message):
        assert future.done()
        ends.append(status)
        if end_fails:
            raise BloodHoundHTTPError("temporary failure", 500)
        return original_end(status, message)

    monkeypatch.setattr(mock_service.client, "end_job", end)
    mock_service._shutdown()

    assert ends == [JobStatus.COMPLETE]
    assert mock_bloodhound_api.app.state.jobs_current_requests == 1
    assert mock_bloodhound_api.app.state.job_ended is (not end_fails)
    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == []
    assert mock_bloodhound_api.app.state.collector_job_end_requests == []
    assert mock_service.worker.future is mock_service.worker.job_running is None


@pytest.mark.parametrize(
    "upload_error",
    [
        BloodHoundHTTPError("temporary error", 500),
        BloodHoundHTTPError("rate limited", 429),
        requests.ConnectionError("connection interrupted"),
        requests.Timeout("upload timed out"),
    ],
)
def test_cloud_completion_retries_remaining_uploads_before_ending(
    mock_managed_service, monkeypatch, tmp_path, upload_error
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / "nodes.json", output / "edges.json"]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    status = SchedulerStatus()
    status.start()
    status.reserve(job_id, "awaiting_upload")
    service.jobs.status = status
    calls = []

    def upload(job, data, **kwargs):
        assert job == job_id
        calls.append(data.read())
        if len(calls) == 2:
            raise upload_error

    def end(job, outcome, **kwargs):
        calls.append((job, outcome))

    monkeypatch.setattr(service.client, "upload_cloud_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_cloud_collector_job", end)

    with pytest.raises(type(upload_error)):
        service.jobs._handle_completed_job(job_id)
    assert result.uploaded_files == 1
    assert service.worker.future is future
    assert service.worker.job_running == job_id
    assert output.exists()
    assert status.snapshot()["jobs"][job_id]["state"] == "uploading"

    service.jobs._handle_completed_job(job_id)
    assert calls == [
        b"file-0",
        b"file-1",
        b"file-1",
        (str(job_id), CloudCollectorJobOutcome.SUCCEEDED),
    ]
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()
    assert status.snapshot()["available_slots"] == 1


@pytest.mark.parametrize("status", [400, 401, 403, 415])
@pytest.mark.parametrize("retry_end", [False, True])
def test_permanent_upload_rejection_ends_failed_without_retrying_upload(
    mock_managed_service, monkeypatch, tmp_path, caplog, status, retry_end
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(3)]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    uploads = []
    ends = []

    def upload(job, data, **kwargs):
        uploads.append((job, data.read()))
        if len(uploads) == 2:
            raise BloodHoundHTTPError("sensitive-response-body", status)

    def end(job, outcome, *, failure_message, **kwargs):
        ends.append((job, outcome, failure_message))
        if retry_end and len(ends) == 1:
            raise BloodHoundHTTPError("temporary error", 500)

    monkeypatch.setattr(service.client, "upload_cloud_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_cloud_collector_job", end)

    if retry_end:
        with pytest.raises(BloodHoundHTTPError):
            service.jobs._handle_completed_job(job_id)
        assert service.worker.future is future
        assert service.worker.job_running == job_id
        assert output.exists()

    service.jobs._handle_completed_job(job_id)

    assert uploads == [(job_id, b"file-0"), (job_id, b"file-1")]
    assert ends == [
        (
            job_id,
            CloudCollectorJobOutcome.FAILED,
            f"Collector data upload rejected (HTTP {status})",
        )
    ] * (2 if retry_end else 1)
    assert "sensitive-response-body" not in caplog.text
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()


@pytest.mark.parametrize("status", [404, 409])
def test_upload_for_missing_or_stopped_job_aborts_without_reporting_outcome(
    mock_managed_service, monkeypatch, tmp_path, caplog, status
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    data_file = output / "graph.json"
    data_file.write_bytes(b"graph")
    future = Future()
    future.set_result(
        Result(results={}, job_id=job_id, output_path=output, data_files=[data_file])
    )
    service.worker.job_running = job_id
    service.worker.future = future
    service.jobs.next_heartbeat_at = 30
    scheduler_status = SchedulerStatus()
    scheduler_status.start()
    scheduler_status.reserve(job_id, "awaiting_upload")
    service.jobs.status = scheduler_status

    def upload(job, data, **kwargs):
        raise BloodHoundHTTPError("sensitive-response-body", status)

    def unexpected_end(*args, **kwargs):
        raise AssertionError("A missing or stopped job must not receive an outcome")

    monkeypatch.setattr(service.client, "upload_cloud_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_cloud_collector_job", unexpected_end)
    service.jobs._handle_completed_job(job_id)

    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None
    assert scheduler_status.snapshot()["jobs"] == {}
    assert scheduler_status.snapshot()["available_slots"] == 1
    assert not output.exists()
    assert "sensitive-response-body" not in caplog.text


def test_cloud_end_retry_does_not_upload_accepted_files_again(
    mock_managed_service, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    data_file = output / "nodes.json"
    data_file.write_bytes(b"graph")
    result = Result(
        results={}, job_id=job_id, output_path=output, data_files=[data_file]
    )
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    status = SchedulerStatus()
    status.start()
    status.reserve(job_id, "awaiting_upload")
    service.jobs.status = status
    uploads = []
    ends = []
    monkeypatch.setattr(
        service.client,
        "upload_cloud_collector_job_data",
        lambda job, data, **kwargs: uploads.append(data.read()),
    )

    snapshots = []

    def end(job, outcome, **kwargs):
        snapshots.append(status.snapshot())
        ends.append((job, outcome))
        if len(ends) == 1:
            raise BloodHoundHTTPError("temporary error", 500)

    monkeypatch.setattr(service.client, "end_cloud_collector_job", end)
    with pytest.raises(BloodHoundHTTPError):
        service.jobs._handle_completed_job(job_id)
    assert output.exists()
    assert service.worker.future is future
    service.jobs._handle_completed_job(job_id)
    assert uploads == [b"graph"]
    assert ends == [(str(job_id), CloudCollectorJobOutcome.SUCCEEDED)] * 2
    assert snapshots[0] == snapshots[1]
    assert snapshots[0]["jobs"][job_id]["state"] == "finalizing"
    assert status.snapshot()["available_slots"] == 1
    assert not output.exists()


def test_cloud_collection_failure_ends_failed_without_upload(
    mock_managed_service, monkeypatch
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    future = Future()
    future.set_exception(ExtensionNotFoundError("missing collector"))
    service.worker.job_running = job_id
    service.worker.future = future
    ends = []
    monkeypatch.setattr(
        service.client,
        "end_cloud_collector_job",
        lambda *args, **kwargs: ends.append((args, kwargs)),
    )

    def unexpected_upload(*args, **kwargs):
        raise AssertionError("Failed collections must not upload")

    monkeypatch.setattr(
        service.client, "upload_cloud_collector_job_data", unexpected_upload
    )
    service.jobs._handle_completed_job(job_id)
    assert ends[0][0] == (str(job_id), CloudCollectorJobOutcome.FAILED)
    assert ends[0][1]["failure_message"] == "Collector 'openhound-sample' not found"
    assert service.worker.future is service.worker.job_running is None


@pytest.mark.parametrize("saved_runs", [False, True])
def test_cloud_collection_stages_then_uploads_before_job_end(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path, saved_runs
):
    service = mock_managed_service
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / ".dlt"))
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__NODE_COUNT", "3")
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__SOFTWARE_PER_COMPUTER", "2")
    if saved_runs:
        monkeypatch.setenv("OPENHOUND__RUNS_DIRECTORY", str(tmp_path / "runs"))
    monkeypatch.setattr(
        scheduler_worker.dataflow,
        "Path",
        lambda value: tmp_path if value == "/tmp/openhound" else Path(value),
    )
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    result = _subprocess_collect("sample", job_id, cloud_collection=True)
    assert result.data_files
    assert mock_bloodhound_api.app.state.managed_ingest_requests == []
    assert mock_bloodhound_api.app.state.ingested_nodes == 0
    assert mock_bloodhound_api.app.state.ingested_edges == 0

    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    service.jobs._handle_completed_job(job_id)

    state = mock_bloodhound_api.app.state
    assert state.managed_ingest_requests == [str(job_id)] * len(result.data_files)
    assert state.managed_ingested_nodes == 13
    assert state.managed_ingested_edges == 15
    assert state.collector_job_end_requests == [
        {"job_id": str(job_id), "body": {"outcome": "succeeded"}}
    ]
    assert state.job_ended is False
    assert not result.output_path.exists()
    if saved_runs:
        workspace = result.output_path.parent
        assert (workspace / "run.json").is_file()
        assert (workspace / "raw" / "sample").is_dir()
        assert (workspace / "pipelines" / "sample_convert" / "state.json").is_file()


def test_failed_cloud_conversion_cleans_up_staged_files(monkeypatch, tmp_path):
    output = tmp_path / "openhound-job-test"

    def staging_directory(*, prefix):
        assert prefix == "openhound-job-"
        output.mkdir()
        return str(output)

    monkeypatch.setattr(scheduler_worker.tempfile, "mkdtemp", staging_directory)
    collector = SimpleNamespace(name="example", package_version="1", metadata=None)
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )

    def fail(extension, output_path):
        (output_path / "partial.json").write_text("partial")
        raise RuntimeError("conversion failed")

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", fail)

    with pytest.raises(CloudConfigurationError, match="check worker logs"):
        _subprocess_collect(
            "example",
            "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d",
            cloud_collection=True,
        )
    assert not output.exists()


def test_cloud_completion_streams_graph_to_api_before_ending(
    mock_managed_service, mock_bloodhound_api, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    data_file = output / "graph.json"
    payload = json.loads(
        (Path(__file__).parent / "test_data" / "sample_graph.json").read_text()
    )
    for node in payload["graph"]["nodes"]:
        node["properties"]["environmentid"] = "test-environment"
    content = json.dumps(payload).encode()
    data_file.write_bytes(content)
    graph = Graph.model_validate_json(content)
    future = Future()
    future.set_result(
        Result(results={}, job_id=job_id, output_path=output, data_files=[data_file])
    )
    service.worker.job_running = job_id
    service.worker.future = future

    service.jobs._handle_completed_job(job_id)

    state = mock_bloodhound_api.app.state
    assert state.managed_ingest_requests == [str(job_id)]
    assert state.managed_ingested_nodes == len(graph.graph.nodes)
    assert state.managed_ingested_edges == len(graph.graph.edges)
    assert state.collector_job_end_requests == [
        {"job_id": str(job_id), "body": {"outcome": "succeeded"}}
    ]
    assert state.ingested_nodes == 0
    assert state.ingested_edges == 0
    assert state.job_ended is False
    assert not output.exists()

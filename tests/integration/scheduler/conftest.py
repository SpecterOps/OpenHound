import json
from concurrent.futures import Future
from contextlib import contextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from queue import Queue
from types import SimpleNamespace

import pytest

from openhound.core.clients import bloodhound
from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.scheduler import cloud_jobs
from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.service import Service
from tests.bhe_job_data import load_json

from .helpers import CLAIMED_PARAMS, COLLECTOR_SECRETS


@pytest.fixture
def make_service(bhe_http_transport, monkeypatch, request):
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

    @contextmanager
    def complete_request(send, body):
        # Keep the signed request in-process so it reaches the FastAPI mock.
        send(body)
        yield lambda timeout: True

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
        params=deepcopy(CLAIMED_PARAMS),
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

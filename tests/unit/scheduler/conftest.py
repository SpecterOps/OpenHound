from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from openhound.core.clients.bloodhound_enterprise import BloodHoundEnterprise
from openhound.scheduler import service as scheduler_service
from openhound.scheduler import worker as scheduler_worker


@pytest.fixture
def make_service(monkeypatch):
    """Use the scheduler and worker bookkeeping with a stub client and executor."""

    def make_executor(**kwargs):
        executor = Mock(_processes={})
        executor.submit.side_effect = lambda *args, **kwargs: Future()
        return executor

    monkeypatch.setattr(scheduler_worker, "ProcessPoolExecutor", make_executor)
    monkeypatch.setattr(scheduler_worker.openhound_logging, "WorkerLogRouter", Mock())

    def create(*, managed=False):
        client = Mock(spec=BloodHoundEnterprise)
        client.management_available = SimpleNamespace(data=[])
        client.jobs_available = SimpleNamespace(data=[])
        monkeypatch.setattr(
            scheduler_service, "BloodHoundEnterprise", lambda **kwargs: client
        )
        return scheduler_service.Service(
            bhe_uri="http://localhost:8000",
            token_key="test-key",
            token_id="test-id",
            collector_name="openhound-faker",
            cloud_collection=managed,
        )

    return create


@pytest.fixture
def mock_service(make_service):
    return make_service()


@pytest.fixture
def mock_managed_service(make_service):
    return make_service(managed=True)

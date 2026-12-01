import logging
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import pytest

from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import ManagedJobOutcome
from openhound.core.clients.models.jobs import CollectorJob, CollectorJobsAvailable
from openhound.scheduler import cloud_jobs
from openhound.scheduler.cloud_jobs import (
    CloudJobProcessingError,
    CloudRuntimeUnavailableError,
)
from openhound.scheduler.worker import (
    ExtensionNotFoundError,
)
from tests.bhe_job_data import load_json


def test_cloud_collector_job_check_returns_no_job_for_empty_queue(mock_managed_service):
    client = mock_managed_service.client
    client.available_collector_jobs.return_value = (
        CollectorJobsAvailable.model_validate(
            load_json("collector_jobs_available_empty.json")
        )
    )

    assert mock_managed_service.jobs.check_cloud_collector_jobs() is None
    client.available_collector_jobs.assert_called_once_with("openhound-faker")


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
    ids=[
        "different-job-id",
        "different-job-key",
        "already-running",
        "missing-owner",
        "missing-claim-time",
        "missing-expiry",
        "expired",
        "timezone-naive-expiry",
    ],
)
def test_unusable_claim_response_blocks_credentials_and_retains_id(
    mock_managed_service, field, value, caplog
):
    service = mock_managed_service
    payload = load_json("collector_jobs_available_with_job.json")
    service.client.available_collector_jobs.return_value = (
        CollectorJobsAvailable.model_validate(payload)
    )
    job = payload["data"]["jobs"][0]
    job_id = job["id"]
    now = datetime.now(UTC)
    job.update(
        secret_key_id="private-secret-reference",
        status="claimed",
        claimed_by="33333333-3333-3333-3333-333333333333",
        claimed_at=now,
        claim_expires_at=now + timedelta(minutes=15),
    )
    job[field] = value
    service.client.claim_collector_job.return_value = CollectorJob.model_validate(job)
    service.jobs.secrets_manager = Mock()
    service.jobs.cloud_job_runner = Mock()

    with caplog.at_level(logging.DEBUG), pytest.raises(CloudJobProcessingError):
        service.jobs._poll_cloud_jobs()

    service.client.claim_collector_job.assert_called_once_with(job_id)
    assert service.jobs._pending_cloud_claim == job_id
    service.jobs.secrets_manager.get_secret.assert_not_called()
    service.jobs.cloud_job_runner.assert_not_called()
    service.client.end_collector_job.assert_not_called()
    assert (
        "Cloud Collection claim response does not confirm a usable claim."
        in caplog.text
    )
    assert "Credential validation failed" not in caplog.text
    assert all(
        "private-secret-reference" not in repr(r.__dict__) for r in caplog.records
    )


def test_cloud_start_failure_does_not_launch_worker(mock_managed_service):
    service = mock_managed_service
    service.client.start_collector_job.side_effect = BloodHoundHTTPError(
        "conflict", 409
    )

    with pytest.raises(BloodHoundHTTPError) as error:
        service.jobs.run_claimed_job("collector-job-123", {}, {})

    assert error.value.code == 409
    service.worker.executor.submit.assert_not_called()
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


def test_cloud_runtime_normalizes_uuid_at_entry(mock_managed_service):
    job_id = UUID("e0d43dbd-2cdf-4d68-9a81-2f95cd58a92f")

    mock_managed_service.jobs.run_claimed_job(job_id, {}, {})

    mock_managed_service.client.start_collector_job.assert_called_once_with(str(job_id))
    assert mock_managed_service.worker.job_running == str(job_id)
    (submission,) = mock_managed_service.worker.executor.submit.call_args_list
    args = submission.args
    assert args[2] == str(job_id)


def test_running_already_claimed_job_starts_without_claiming_again(
    mock_managed_service, caplog
):
    service = mock_managed_service
    job_id = "collector-job-123"
    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        service.jobs.run_claimed_job(
            job_id, {"node_count": 4}, {"token": "secret-value"}
        )

    service.client.claim_collector_job.assert_not_called()
    service.client.start_collector_job.assert_called_once_with(job_id)
    (submission,) = service.worker.executor.submit.call_args_list
    assert submission.args[1:] == (
        "openhound-faker",
        job_id,
        {"node_count": 4},
        {"token": "secret-value"},
        True,
    )
    assert service.worker.job_running == job_id
    assert "claimed successfully" not in caplog.text
    assert "started successfully" in caplog.text
    assert "secret-value" not in caplog.text


def test_claimed_job_cannot_start_while_another_job_runs(mock_managed_service):
    service = mock_managed_service
    service.jobs.run_claimed_job("first-job", {}, {})

    with pytest.raises(RuntimeError, match="Job first-job is already running"):
        service.jobs.run_claimed_job("collector-job-123", {}, {})

    service.client.start_collector_job.assert_called_once_with("first-job")
    assert service.worker.job_running == "first-job"


def test_cloud_collection_failure_ends_failed_without_upload(mock_managed_service):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    future = Future()
    future.set_exception(ExtensionNotFoundError("missing collector"))
    service.worker.job_running = job_id
    service.worker.future = future
    service.jobs._handle_completed_job(job_id)

    service.client.upload_collector_job_data.assert_not_called()
    service.client.end_collector_job.assert_called_once_with(
        job_id,
        ManagedJobOutcome.FAILED,
        failure_message="Collector 'openhound-faker' not found",
        before_attempt=None,
    )
    assert service.worker.future is service.worker.job_running is None


def test_heartbeat_cadence_uses_attempt_start_with_request_latency(
    mock_managed_service, monkeypatch
):
    service = mock_managed_service
    clock = SimpleNamespace(now=0)
    monkeypatch.setattr(
        cloud_jobs, "time", SimpleNamespace(monotonic=lambda: clock.now)
    )
    job_id = "collector-job-123"
    service.jobs.run_claimed_job(job_id, {}, {})
    starts = []

    def slow_heartbeat(job, **kwargs):
        starts.append(clock.now)
        clock.now += 7

    service.client.heartbeat_collector_job.side_effect = slow_heartbeat
    for now in (300, 600, 900):
        clock.now = now
        service._poll()
        assert service.jobs.next_heartbeat_at == now + 300, f"after heartbeat at {now}s"
        assert service.jobs._heartbeat_delay(1000) == 293, f"after heartbeat at {now}s"
    assert starts == [300, 600, 900]


def test_cloud_runtime_dependency_fails_before_claim_or_legacy_work(
    mock_managed_service,
):
    mock_managed_service.jobs.cloud_job_runner = None
    with pytest.raises(
        CloudRuntimeUnavailableError, match="Cloud Collection runtime is required"
    ):
        mock_managed_service.jobs._poll_cloud_jobs()
    assert mock_managed_service.client.mock_calls == []

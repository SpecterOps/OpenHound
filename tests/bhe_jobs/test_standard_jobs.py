import logging
import traceback
from concurrent.futures import Future
from concurrent.futures.process import BrokenProcessPool
from pathlib import Path
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from openhound.core.clients import bloodhound, bloodhound_enterprise
from openhound.core.clients.aws_secrets_manager import (
    AWSSecretsManager,
    SecretPermissionError,
)
from openhound.core.clients.bhe_credentials import AWSBHECredentials
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import JobStatus
from openhound.core.clients.models.jobs import (
    ManagementOperation,
    ManagementOperationStatus,
    ManagementOperationType,
)
from openhound.scheduler import service as scheduler_service
from openhound.scheduler import standard_jobs
from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.worker import (
    ExtensionNotFoundError,
    Result,
    _subprocess_collect,
)

from .helpers import FakeClock, _support_bundle_operation


def test_standard_discovery_returns_integer_job_without_starting_it(
    mock_service, mock_bloodhound_api
):
    """Discovery returns the Standard job; starting it is a separate action."""

    job = mock_service.jobs.check_jobs()
    assert job is not None
    assert job.id == 123
    assert isinstance(job.id, int)
    assert mock_bloodhound_api.app.state.job_started is False


def test_jobs_no_jobs_available(mock_service, mock_bloodhound_api):
    """Test that _check_jobs returns no jobs available."""

    mock_bloodhound_api.app.state.job_started = True
    assert mock_service.jobs.check_jobs() is None


def test_poll_starts_new_job(mock_service, mock_bloodhound_api, monkeypatch):
    """Polling starts and submits the discovered Standard job."""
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
    assert submitted_args[0][1:] == ("openhound-faker", 123, None, None)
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
        "message": "Collector 'openhound-faker' completed successfully",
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
        "message": "Collector 'openhound-faker' not found",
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
        "message": "Collection worker for 'openhound-faker' was terminated abruptly",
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
        "message": "Failed to start collector 'openhound-faker': worker pool was broken",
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


def test_standard_collection_ingests_directly_before_reporting_completion(
    mock_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    """Run the DLT pipeline with the openhound-faker collector + check the amount of ingested nodes + edges"""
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

    result = _subprocess_collect("faker", 123)

    assert result.job_id == 123
    assert mock_bloodhound_api.app.state.ingested_nodes == 1000
    assert mock_bloodhound_api.app.state.ingested_edges == 10000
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


@pytest.mark.parametrize(
    "collection_error",
    [None, RuntimeError("collection failed")],
    ids=["collected", "collection-failed"],
)
@pytest.mark.parametrize(
    "report_error",
    [BloodHoundHTTPError("unauthorized", 401), RuntimeError("refresh failed")],
    ids=["unauthorized", "refresh-failed"],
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


@pytest.mark.parametrize(
    "end_fails", [False, True], ids=["end-confirmed", "end-unconfirmed"]
)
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

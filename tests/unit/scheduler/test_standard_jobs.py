from concurrent.futures import Future
from unittest.mock import PropertyMock

import pytest

from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import JobStatus
from openhound.scheduler.worker import (
    Result,
)


def test_poll_does_not_submit_while_a_job_is_running(mock_service):
    mock_service.worker.job_running = 420
    mock_service.worker.future = Future()

    mock_service._poll()

    mock_service.worker.executor.submit.assert_not_called()
    assert mock_service.worker.job_running == 420


def test_checkin_calls_jobs_current_when_job_running(mock_service, monkeypatch):
    mock_service.worker.job_running = 123
    jobs_current = PropertyMock()
    monkeypatch.setattr(
        type(mock_service.client), "jobs_current", jobs_current, raising=False
    )

    mock_service._poll()

    jobs_current.assert_called_once_with()


def test_checkin_skips_jobs_current_when_idle(mock_service, monkeypatch):
    jobs_current = PropertyMock()
    monkeypatch.setattr(
        type(mock_service.client), "jobs_current", jobs_current, raising=False
    )

    mock_service._poll()

    jobs_current.assert_not_called()


def test_checkin_logs_transient_failure_without_stopping_poll(
    mock_service, monkeypatch, caplog
):
    mock_service.worker.job_running = 123
    jobs_current = PropertyMock(side_effect=RuntimeError("BHE unreachable"))
    monkeypatch.setattr(
        type(mock_service.client), "jobs_current", jobs_current, raising=False
    )

    mock_service._poll()

    jobs_current.assert_called_once_with()
    assert "Error checking in-progress job" in caplog.text
    assert mock_service.worker.job_running == 123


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
    mock_service, collection_error, report_error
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
    end_job = mock_service.client.end_job
    end_job.side_effect = [report_error, None]

    mock_service._poll()

    assert mock_service.worker.future is future
    assert mock_service.worker.job_running == 123
    (first_report,) = end_job.call_args_list
    assert first_report.args[0] == expected

    mock_service._poll()

    assert mock_service.worker.future is None
    assert mock_service.worker.job_running is None
    assert end_job.call_args_list == [first_report, first_report]

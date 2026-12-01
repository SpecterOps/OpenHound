import logging
import traceback
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID

import pytest
import requests

from openhound.core.clients import bloodhound_enterprise
from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.scheduler import cloud_jobs
from openhound.scheduler import service as scheduler_service
from openhound.scheduler.cloud_jobs import CloudJobProcessingError
from openhound.scheduler.worker import Result, _subprocess_collect

from .helpers import CLAIMED_PARAMS, COLLECTOR_SECRETS, load_json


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
            "job_key": "eq:openhound-faker",
            "sort_by": ["-priority", "created_at"],
        }
    ]
    assert mock_bloodhound_api.app.state.jobs_available_requests == 0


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
            "openhound-faker",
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
        "openhound-faker",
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
@pytest.mark.parametrize(
    "lost_response_first",
    [False, True],
    ids=["direct-rejection", "lost-start-response"],
)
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
    original = service.client.start_collector_job

    def lost_response(job_id):
        original(job_id)
        raise requests.Timeout("raw-provider-secret")

    if lost_response_first:
        monkeypatch.setattr(service.client, "start_collector_job", lost_response)
        with pytest.raises(CloudJobProcessingError):
            jobs._poll_cloud_jobs()
        assert jobs._pending_cloud_start is not None

    monkeypatch.setattr(service.client, "start_collector_job", original)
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
    original = service.client.start_collector_job

    def unavailable(job_id):
        raise requests.Timeout("raw-provider-secret")

    monkeypatch.setattr(service.client, "start_collector_job", unavailable)
    with pytest.raises(CloudJobProcessingError):
        jobs._poll_cloud_jobs()
    assert jobs._pending_cloud_start is not None

    state.collector_job_claim_response["claim_expires_at"] = (
        datetime.now(UTC) - timedelta(seconds=1)
    ).isoformat()
    monkeypatch.setattr(service.client, "start_collector_job", original)
    with pytest.raises(CloudJobProcessingError):
        jobs._poll_cloud_jobs()
    assert jobs._pending_cloud_claim is jobs._pending_cloud_start is None
    assert service.worker.executor.submitted == []
    assert state.collector_job_end_requests == []


@pytest.mark.parametrize("status", [409, 404, 400, 503])
def test_failed_claim_does_not_retrieve_or_end(
    managed_service, mock_bloodhound_api, monkeypatch, caplog, status
):
    state = mock_bloodhound_api.app.state
    attempts = (
        bloodhound_enterprise.MANAGED_JOB_CLAIM_MAX_ATTEMPTS if status == 503 else 1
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
    assert delays == [bloodhound_enterprise.MANAGED_JOB_CLAIM_RETRY_DELAY_SECONDS] * (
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
    ids=["http-429", "http-502", "connection-error", "timeout"],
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
    assert delays == [bloodhound_enterprise.MANAGED_JOB_CLAIM_RETRY_DELAY_SECONDS]
    assert mock_bloodhound_api.app.state.managed_events == [
        "claim",
        "retrieve",
        "start_handoff",
    ]


@pytest.mark.parametrize(
    "resolved_status", [200, 404], ids=["end-accepted", "claim-lost"]
)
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
    max_attempts = bloodhound_enterprise.MANAGED_JOB_END_MAX_ATTEMPTS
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
    assert delays == [bloodhound_enterprise.MANAGED_JOB_END_RETRY_DELAY_SECONDS] * (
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
    assert delays == [bloodhound_enterprise.MANAGED_JOB_END_RETRY_DELAY_SECONDS] * (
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


def test_cloud_scheduler_logs_failure_once_and_retries_reporting_next_poll(
    managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    state = mock_bloodhound_api.app.state
    state.collector_job_claim_response["secret_key_id"] = None
    original_end = managed_service.client.end_collector_job
    reports = []
    pending_at_sleep = []

    def end_job(*args, **kwargs):
        reports.append((args, kwargs))
        if len(reports) == 1:
            raise requests.Timeout("raw-provider-secret")
        return original_end(*args, **kwargs)

    def next_poll(seconds):
        assert seconds == managed_service.interval
        pending_at_sleep.append(managed_service.jobs._pending_cloud_failure)
        if len(pending_at_sleep) == 2:
            managed_service.exit = True

    monkeypatch.setattr(managed_service.client, "end_collector_job", end_job)
    monkeypatch.setattr(scheduler_service.time, "sleep", next_poll)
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
    assert delays == [bloodhound_enterprise.MANAGED_JOB_CLAIM_RETRY_DELAY_SECONDS] * 3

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
    assert (
        "Cloud Collection claim response does not confirm a usable claim."
        in caplog.text
    )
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


def test_cloud_start_failure_does_not_launch_worker(mock_managed_service, monkeypatch):
    service = mock_managed_service
    monkeypatch.setattr(
        service.client,
        "start_collector_job",
        lambda job_id: (_ for _ in ()).throw(BloodHoundHTTPError("conflict", 409)),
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

import logging
from types import SimpleNamespace
from uuid import UUID

import pytest
import requests

from openhound.core.clients import bloodhound, bloodhound_enterprise
from openhound.core.clients.bhe_credentials import AWSBHECredentials, BHECredentials
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import ManagedJobOutcome
from openhound.core.clients.models.jobs import CollectorJob, CollectorJobsAvailable
from tests.bhe_job_data import load_json


@pytest.fixture
def bhe_client():
    return bloodhound_enterprise.BloodHoundEnterprise(
        token_key="test-key", token_id="test-id"
    )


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


def test_upload_artifact_part_uses_bounded_timeouts(bhe_client, monkeypatch):
    captured = {}

    def capture_request(*args, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(bhe_client, "request", capture_request)

    bhe_client.upload_artifact_part("artifact-123", 1, b"part")

    assert captured["timeout"] == (
        bloodhound_enterprise.SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
        bloodhound_enterprise.SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
    )


def test_available_collector_jobs_uses_bounded_timeouts(bhe_client, monkeypatch):
    captured = {}

    def capture_request(*args, **kwargs):
        captured.update(kwargs)
        return SimpleNamespace(
            json=lambda: load_json("collector_jobs_available_empty.json")
        )

    monkeypatch.setattr(bhe_client, "request", capture_request)

    bhe_client.available_collector_jobs("openhound-faker")

    assert captured["timeout"] == (
        bloodhound_enterprise.MANAGED_COLLECTOR_JOB_AVAILABLE_CONNECT_TIMEOUT_SECONDS,
        bloodhound_enterprise.MANAGED_COLLECTOR_JOB_AVAILABLE_READ_TIMEOUT_SECONDS,
    )


@pytest.mark.parametrize(
    "operation", ["start", "heartbeat"], ids=["start", "heartbeat"]
)
def test_collector_job_lifecycle_uses_bounded_timeout(
    bhe_client, monkeypatch, operation
):
    requests_sent = []
    monkeypatch.setattr(
        bhe_client,
        "request",
        lambda *args, **kwargs: requests_sent.append(kwargs),
    )

    getattr(bhe_client, f"{operation}_collector_job")("collector-job-123")

    assert len(requests_sent) == 1
    assert [request["timeout"] for request in requests_sent] == [
        (
            bloodhound_enterprise.MANAGED_JOB_LIFECYCLE_CONNECT_TIMEOUT_SECONDS,
            bloodhound_enterprise.MANAGED_JOB_LIFECYCLE_READ_TIMEOUT_SECONDS,
        )
    ]


def test_end_cloud_job_uses_bounded_timeouts(bhe_client, monkeypatch):
    captured = {}

    def capture_request(*args, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(bhe_client, "request", capture_request)

    bhe_client.end_collector_job("collector-job-123", ManagedJobOutcome.SUCCEEDED)

    assert captured["timeout"] == (
        bloodhound_enterprise.MANAGED_JOB_END_CONNECT_TIMEOUT_SECONDS,
        bloodhound_enterprise.MANAGED_JOB_END_READ_TIMEOUT_SECONDS,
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
    bhe_client, monkeypatch, caplog, transient_error
):
    attempts = 0
    delays = []

    def flaky_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise transient_error
        return object()

    monkeypatch.setattr(bhe_client, "request", flaky_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with caplog.at_level(
        logging.DEBUG, logger="openhound.core.clients.bloodhound_enterprise"
    ):
        bhe_client.end_collector_job("collector-job-123", ManagedJobOutcome.SUCCEEDED)

    assert attempts == 2
    assert delays == [bloodhound_enterprise.MANAGED_JOB_END_RETRY_DELAY_SECONDS]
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
    bhe_client, monkeypatch
):
    attempts = 0
    delays = []

    def unavailable(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise BloodHoundHTTPError("temporarily unavailable", 503)

    monkeypatch.setattr(bhe_client, "request", unavailable)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with pytest.raises(BloodHoundHTTPError) as error:
        bhe_client.end_collector_job("collector-job-123", ManagedJobOutcome.FAILED)

    assert error.value.code == 503
    assert attempts == 4
    assert delays == [bloodhound_enterprise.MANAGED_JOB_END_RETRY_DELAY_SECONDS] * (
        bloodhound_enterprise.MANAGED_JOB_END_MAX_ATTEMPTS - 1
    )


def test_end_cloud_job_does_not_retry_non_transient_client_error(
    bhe_client, monkeypatch
):
    attempts = 0
    delays = []

    def bad_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise BloodHoundHTTPError("bad request", 400)

    monkeypatch.setattr(bhe_client, "request", bad_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with pytest.raises(BloodHoundHTTPError) as error:
        bhe_client.end_collector_job("collector-job-123", ManagedJobOutcome.FAILED)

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
    bhe_client, monkeypatch, request_error
):
    attempts = 0
    delays = []

    def invalid_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise request_error

    monkeypatch.setattr(bhe_client, "request", invalid_request)
    monkeypatch.setattr(bloodhound_enterprise.time, "sleep", delays.append)

    with pytest.raises(type(request_error)):
        bhe_client.end_collector_job("collector-job-123", ManagedJobOutcome.FAILED)

    assert attempts == 1
    assert delays == []


def test_collector_job_queue_response_parses_contract_fields(bhe_client, monkeypatch):
    payload = load_json("collector_jobs_available_with_jobs.json")
    monkeypatch.setattr(
        bhe_client, "request", lambda **kwargs: SimpleNamespace(json=lambda: payload)
    )

    response = bhe_client.available_collector_jobs("openhound-faker")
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
    assert job.job_key == "openhound-faker"
    assert job.version == "v2"
    assert job.params == {
        "sources": {
            "source": {
                "random": {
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


def test_support_bundle_retry_preserves_broad_request_exception_policy(
    bhe_client, monkeypatch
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

    result = bhe_client._retry_support_bundle_request(
        "test support bundle request", request
    )

    assert result == "ok"
    assert attempts == 2
    assert delays == [bloodhound_enterprise.SUPPORT_BUNDLE_RETRY_DELAY_SECONDS]


def test_cloud_refresh_rejects_invalid_id_and_recovers(bhe_client, monkeypatch):
    from openhound.core.clients.bhe_credentials import (
        InvalidBHECredentialsSecret,
    )

    secret = {"token_id": "invalid-id", "token_key": "new-key"}
    provider = AWSBHECredentials("bhe", SimpleNamespace(get_secret=lambda _: secret))
    client = bhe_client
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


def test_claim_sends_bodyless_post_with_bounded_timeout(bhe_client, monkeypatch):
    job = load_json("collector_jobs_available_with_job.json")["data"]["jobs"][0]
    job_id = job["id"]
    requests_sent = []

    def request(**kwargs):
        requests_sent.append(kwargs)
        return SimpleNamespace(status_code=200, json=lambda: {"data": {"job": job}})

    monkeypatch.setattr(bloodhound.requests, "request", request)
    bhe_client.claim_collector_job(job_id)

    (sent,) = requests_sent
    assert sent["method"] == "POST"
    assert (
        sent["url"] == f"{bhe_client.base_uri}/api/v2/collie-job-queue/{job_id}/claim"
    )
    assert sent["data"] is None
    assert sent["timeout"] == (
        bloodhound_enterprise.MANAGED_JOB_CLAIM_CONNECT_TIMEOUT_SECONDS,
        bloodhound_enterprise.MANAGED_JOB_CLAIM_READ_TIMEOUT_SECONDS,
    )


@pytest.mark.parametrize("has_schedule", [False, True], ids=["no-schedule", "schedule"])
@pytest.mark.parametrize("has_profile", [False, True], ids=["no-profile", "profile"])
def test_claim_parses_job_with_optional_associations(
    bhe_client, monkeypatch, has_schedule, has_profile
):
    job, associated_job = load_json("collector_jobs_available_with_jobs.json")["data"][
        "jobs"
    ]
    schedule_id = associated_job["job_schedule_id"] if has_schedule else None
    profile_id = associated_job["job_profile_id"] if has_profile else None
    params = {"sources": {"source": {"random": {"node_count": 4}}}}
    job.update(
        job_schedule_id=schedule_id,
        job_profile_id=profile_id,
        status="claimed",
        params=params,
    )
    monkeypatch.setattr(
        bhe_client,
        "request",
        lambda **kwargs: SimpleNamespace(json=lambda: {"data": {"job": job}}),
    )
    job_id = job["id"]
    claimed = bhe_client.claim_collector_job(job_id)

    assert claimed == CollectorJob.model_validate(job)
    assert claimed.id == UUID(job_id)
    assert claimed.job_schedule_id == (UUID(schedule_id) if schedule_id else None)
    assert claimed.job_profile_id == (UUID(profile_id) if profile_id else None)
    assert claimed.job_type_id == 7
    assert isinstance(claimed.job_type_id, int)
    assert claimed.version == "v2"
    assert claimed.params == params

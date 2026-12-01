import logging
import traceback

import pytest

import openhound
from openhound.core.clients import bloodhound_enterprise
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import (
    BloodHoundEnterprise,
    ManagedJobOutcome,
)
from tests.bhe_job_data import load_json


@pytest.fixture
def bhe_client(bhe_http_transport, monkeypatch):
    monkeypatch.setattr(openhound, "__version__", "0.3.0rc1")
    return BloodHoundEnterprise(token_key="test-key", token_id="test-id")


def test_client_update_sends_metadata(bhe_client, mock_bloodhound_api, monkeypatch):
    monkeypatch.setattr(
        bloodhound_enterprise.socket, "gethostname", lambda: "test-host"
    )
    monkeypatch.setattr(
        bloodhound_enterprise.socket,
        "gethostbyname",
        lambda hostname: "192.0.2.10",
    )

    bhe_client.update_client_metadata()

    assert mock_bloodhound_api.app.state.client_update_payload == {
        "Address": "192.0.2.10",
        "Hostname": "test-host",
        "Version": "v0.3.0-rc1",
    }


def test_client_update_uses_unknown_when_hostname_lookup_fails(
    bhe_client, mock_bloodhound_api, monkeypatch
):
    def raise_error():
        raise OSError("hostname unavailable")

    monkeypatch.setattr(bloodhound_enterprise.socket, "gethostname", raise_error)

    bhe_client.update_client_metadata()

    assert mock_bloodhound_api.app.state.client_update_payload == {
        "Address": "unknown",
        "Hostname": "unknown",
        "Version": "v0.3.0-rc1",
    }


def test_client_update_uses_unknown_when_ip_lookup_fails(
    bhe_client, mock_bloodhound_api, monkeypatch
):
    monkeypatch.setattr(
        bloodhound_enterprise.socket, "gethostname", lambda: "test-host"
    )

    def raise_error(hostname: str):
        raise OSError(f"{hostname} unavailable")

    monkeypatch.setattr(bloodhound_enterprise.socket, "gethostbyname", raise_error)

    bhe_client.update_client_metadata()

    assert mock_bloodhound_api.app.state.client_update_payload == {
        "Address": "unknown",
        "Hostname": "test-host",
        "Version": "v0.3.0-rc1",
    }


def test_queue_http_error_is_logged_and_re_raised(
    bhe_client, mock_bloodhound_api, caplog
):
    state = mock_bloodhound_api.app.state
    state.collector_job_queue_error_status = 503

    with caplog.at_level(logging.ERROR), pytest.raises(BloodHoundHTTPError) as error:
        bhe_client.available_collector_jobs("openhound-faker")

    assert error.value.code == 503
    assert len(state.collector_job_queue_requests) == 1
    assert [
        record.getMessage()
        for record in caplog.records
        if record.name == bloodhound_enterprise.__name__
        and record.levelno == logging.ERROR
    ] == ["Cloud Collection job queue request failed."]


@pytest.mark.parametrize(
    ("outcome", "failure_message", "metadata", "expected_body"),
    [
        (
            ManagedJobOutcome.SUCCEEDED,
            None,
            None,
            {"outcome": "succeeded"},
        ),
        (
            ManagedJobOutcome.FAILED,
            "Collection failed",
            {"phase": "collect"},
            {
                "outcome": "failed",
                "failure_message": "Collection failed",
                "metadata": {"phase": "collect"},
            },
        ),
    ],
    ids=["succeeded", "failed-with-diagnostics"],
)
def test_end_cloud_job_sends_cloud_outcome(
    bhe_client,
    mock_bloodhound_api,
    outcome,
    failure_message,
    metadata,
    expected_body,
):
    bhe_client.end_collector_job(
        "collector-job-123",
        outcome,
        failure_message=failure_message,
        metadata=metadata,
    )

    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": "collector-job-123", "body": expected_body}
    ]


@pytest.mark.parametrize(
    "operation", ["start", "heartbeat"], ids=["start", "heartbeat"]
)
def test_collector_job_lifecycle_uses_bodyless_request(
    bhe_client, mock_bloodhound_api, operation
):
    job_id = "e0d43dbd-2cdf-4d68-9a81-2f95cd58a92f"
    getattr(bhe_client, f"{operation}_collector_job")(job_id)

    state = mock_bloodhound_api.app.state
    assert getattr(state, f"collector_job_{operation}_requests") == [(job_id, b"")]
    other = "heartbeat" if operation == "start" else "start"
    assert getattr(state, f"collector_job_{other}_requests") == []


@pytest.mark.parametrize("operation", ["available", "claim"])
@pytest.mark.parametrize("field", ["job_schedule_id", "job_profile_id"])
@pytest.mark.parametrize(
    "value", ["not-a-uuid", 42, "42"], ids=["malformed", "integer", "numeric-string"]
)
def test_cloud_queue_clients_reject_invalid_associations(
    bhe_client, mock_bloodhound_api, operation, field, value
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
            bhe_client.available_collector_jobs("openhound-faker")
        assert len(state.collector_job_queue_requests) == 1
    else:
        with pytest.raises(
            RuntimeError, match="^Invalid Cloud Collection claim response$"
        ):
            bhe_client.claim_collector_job(job["id"])
        assert len(state.collector_job_claim_requests) == 1


def test_create_artifact_upload_preserves_entire_create_response(bhe_client, tmp_path):
    bundle = tmp_path / "support-bundle.zip"
    bundle.write_bytes(b"support bundle")

    session = bhe_client.create_artifact_upload("operation-123", bundle)

    assert session.artifact_id == "artifact-123"
    assert session.client_id == "client-123"
    assert session.storage_key.endswith("support_bundle_2026-01-01_00-00-00.zip")
    assert session.status == "pending"
    assert session.missing_parts == [1]
    assert session.management_operation.id == "operation-123"
    assert session.management_operation.artifact_id == session.artifact_id


def test_invalid_claim_response_redacts_parsing_error(
    bhe_client, mock_bloodhound_api, caplog
):
    mock_bloodhound_api.app.state.collector_job_claim_response["id"] = (
        "private-credential-value"
    )
    with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError) as raised:
        bhe_client.claim_collector_job("job-id")
    assert "private-credential-value" not in "".join(
        traceback.format_exception(raised.value)
    )
    assert "private-credential-value" not in caplog.text

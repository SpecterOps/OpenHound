import json
import logging
import os
from concurrent.futures import Future
from types import SimpleNamespace

import boto3
import dlt
import pytest
from botocore.exceptions import ClientError, CredentialRetrievalError, NoRegionError
from botocore.stub import Stubber

from openhound.core.clients.aws_secrets_manager import (
    AWSSecretsManager,
    SecretPermissionError,
)
from openhound.core.clients.bhe_credentials import AWSBHECredentials
from openhound.core.models.graph import Graph
from openhound.scheduler import service as scheduler_service
from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.cloud_jobs import CloudJobProcessingError
from openhound.scheduler.configuration import CloudConfigurationError
from openhound.scheduler.worker import _subprocess_collect
from tests.bhe_job_data import DATA_ROOT

from ..helpers import CLAIMED_PARAMS, COLLECTOR_SECRETS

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
    managed_service.jobs.cloud_job_runner = managed_service.jobs._run_prepared_cloud_job
    return managed_service


def test_cloud_job_retrieves_full_hierarchy_secret_before_dlt_resolution(
    managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = managed_service
    bhe_credentials = (service.client.token_id, service.client.token_key)
    state = mock_bloodhound_api.app.state
    data_dir = DATA_ROOT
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


@pytest.fixture
def inline_aws_worker(aws_managed_service, monkeypatch):
    """Execute the real submitted worker with a synthetic extension in this process."""
    collector = SimpleNamespace(
        name="aws", dlt_source=object(), package_version="test", metadata=None
    )
    monkeypatch.setattr(scheduler_worker.signal, "signal", lambda *args: None)
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )

    def submit(function, *args, **kwargs):
        future = Future()
        try:
            future.set_result(function(*args, **kwargs))
        except Exception as error:  # noqa: BLE001 - emulate ProcessPoolExecutor
            future.set_exception(error)
        return future

    monkeypatch.setattr(aws_managed_service.worker.executor, "submit", submit)
    return collector


@pytest.mark.parametrize(
    "binary_secret", [False, True], ids=["secret-string", "bhe-utf8-binary"]
)
def test_cloud_aws_hands_claimed_credentials_to_worker_with_scheduler_sdk_identity(
    aws_managed_service,
    mock_bloodhound_api,
    inline_aws_worker,
    binary_secret,
    monkeypatch,
):
    monkeypatch.setenv("AWS_SESSION_TOKEN", "scheduler-session-token")
    monkeypatch.setenv("AWS_CREDENTIAL_EXPIRATION", "2000-01-01T00:00:00Z")
    scheduler = aws_managed_service
    state = mock_bloodhound_api.app.state
    job_id = state.collector_job_claim_response["id"]
    # Secrets Manager continues using the scheduler's identity. Only the worker
    # receives the customer's pair through its job-scoped environment.
    client = boto3.Session(
        aws_access_key_id="scheduler-key",
        aws_secret_access_key="scheduler-secret",
        region_name="us-east-1",
    ).client("secretsmanager")
    scheduler.jobs.secrets_manager = AWSSecretsManager(client)
    retrieval_identities = []

    def record_retrieval_identity(**kwargs):
        retrieval_identities.append(client._request_signer._credentials.access_key)

    client.meta.events.register(
        "before-parameter-build.secrets-manager.GetSecretValue",
        record_retrieval_identity,
    )
    runner = scheduler.jobs.cloud_job_runner

    def handoff(prepared):
        assert str(prepared.job.id) == job_id
        assert prepared.job.external_secret_key_id == AWS_ACCESS_KEY
        assert prepared.credentials == {}
        assert prepared.environment["AWS_ACCESS_KEY_ID"] == AWS_ACCESS_KEY
        assert prepared.environment["AWS_SECRET_ACCESS_KEY"] == AWS_SECRET_KEY
        runner(prepared)

    scheduler.jobs.cloud_job_runner = handoff

    environments_seen = []

    def load_collectors():
        assert state.collector_job_start_requests == [(job_id, b"")], (
            "The scheduler must start the same claimed job before loading the extension"
        )
        assert dlt.config.get("custom.option", str) == "job-value"
        environments_seen.append(
            {
                key: os.environ.get(key)
                for key in (
                    "AWS_ACCESS_KEY_ID",
                    "AWS_SECRET_ACCESS_KEY",
                    "AWS_SESSION_TOKEN",
                    "AWS_CREDENTIAL_EXPIRATION",
                    "AWS_CONFIG_FILE",
                    "AWS_SHARED_CREDENTIALS_FILE",
                )
            }
        )
        return SimpleNamespace(collectors=[inline_aws_worker])

    monkeypatch.setattr(
        scheduler_worker.CollectorManager, "from_entrypoint", load_collectors
    )

    def collect(extension, output_path):
        assert extension is inline_aws_worker
        (output_path / "graph.json").write_text(Graph(graph={}).model_dump_json())
        return {"collect": ["account"], "convert": ["graph"]}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", collect)
    with Stubber(client) as stubber:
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
        assert scheduler.worker.future.result().job_id == job_id
        stubber.assert_no_pending_responses()

    scheduler.jobs._handle_completed_job(job_id)

    assert retrieval_identities == ["scheduler-key"]
    assert client._request_signer._credentials.access_key == "scheduler-key"
    assert environments_seen == [
        {
            "AWS_ACCESS_KEY_ID": AWS_ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": AWS_SECRET_KEY,
            "AWS_SESSION_TOKEN": None,
            "AWS_CREDENTIAL_EXPIRATION": None,
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        }
    ]
    assert state.collector_job_claim_requests == [{"job_id": job_id, "body": b""}]
    assert state.managed_ingest_requests == [job_id]
    assert state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "succeeded"}}
    ]


@pytest.mark.parametrize("failed", [False, True], ids=["success", "failure"])
def test_cloud_aws_job_credentials_stay_isolated(
    aws_managed_service,
    mock_bloodhound_api,
    inline_aws_worker,
    monkeypatch,
    caplog,
    failed,
):
    scheduler = aws_managed_service
    state = mock_bloodhound_api.app.state
    job_id = state.collector_job_claim_response["id"]
    handoffs = []
    runner = scheduler.jobs.cloud_job_runner

    def handoff(prepared):
        handoffs.append(prepared)
        runner(prepared)

    scheduler.jobs.cloud_job_runner = handoff

    def collect(extension, output_path):
        logging.getLogger("example_extension.auth").warning(
            "Synthetic provider diagnostic: %s %s",
            os.environ["AWS_ACCESS_KEY_ID"],
            os.environ["AWS_SECRET_ACCESS_KEY"],
        )
        if failed:
            raise RuntimeError(AWS_SECRET_KEY)
        (output_path / "graph.json").write_text(Graph(graph={}).model_dump_json())
        return {"collect": ["account"], "convert": ["graph"]}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", collect)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "scheduler-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "scheduler-secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "scheduler-session-token")
    monkeypatch.delenv("AWS_SHARED_CREDENTIALS_FILE", raising=False)
    scheduler_environment = dict(os.environ)
    output = []
    with caplog.at_level(logging.DEBUG):
        scheduler._poll()
        if not failed:
            result = scheduler.worker.future.result()
            assert result.data_files, (
                "Successful collection must stage output for inspection"
            )
            output = [repr(result), *(path.read_text() for path in result.data_files)]
        scheduler.jobs._handle_completed_job(job_id)

    environment_after_collection = dict(os.environ)
    changed_variables = sorted(
        name
        for name in scheduler_environment.keys() | environment_after_collection.keys()
        if scheduler_environment.get(name) != environment_after_collection.get(name)
    )
    assert not changed_variables, "Cloud collection changed the scheduler environment"
    assert len(handoffs) == 1
    assert "Synthetic provider diagnostic: [REDACTED] [REDACTED]" in caplog.text
    (request,) = state.collector_job_end_requests
    assert request["job_id"] == job_id
    assert request["body"]["outcome"] == ("failed" if failed else "succeeded")
    assert state.managed_ingest_requests == ([] if failed else [job_id])
    for credential in (AWS_ACCESS_KEY, AWS_SECRET_KEY):
        assert all(credential not in value for value in output)
        assert credential not in repr(handoffs)
        assert credential not in repr(request)
        assert credential not in caplog.text
        assert all(credential not in repr(record.__dict__) for record in caplog.records)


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
    ids=[
        "null-external-key",
        "empty-external-key",
        "blank-external-key",
        "null-secret-reference",
        "empty-secret-reference",
        "blank-secret-reference",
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
    ids=["missing-payload", "json-key-wrapper", "nested-document", "invalid-binary"],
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
    ids=[
        "null-option",
        "empty-option",
        "multiline-option",
        "mixed-list",
        "nested-section",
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


@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG], ids=["info", "debug"])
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
    ids=[
        "missing-region",
        "missing-credentials",
        "expired-refresh",
        "expired-token",
        "access-denied",
        "kms-denied",
        "decryption-failed",
        "missing-secret",
        "sts-denied",
        "read-timeout",
        "network",
        "provider",
        "metadata",
        "invalid-parameter",
        "tainted-context",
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
        r
        for r in caplog.records
        if "Cannot prepare Cloud Collection job" in r.getMessage()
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
    ids=[
        "top-level-credentials",
        "source-credentials",
        "source-section-credentials",
        "named-source-credentials",
        "pipeline-credentials",
        "pipeline-nested-source",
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


@pytest.mark.parametrize(
    "key",
    ["nonstandard-key", "ASIAIOSFODNN7EXAMPLE", "key\n"],
    ids=["nonstandard-id", "temporary-id", "multiline-id"],
)
@pytest.mark.parametrize(
    "secret",
    ["short", "%" * 41, '"quoted-key"', '["key"]', " key\n"],
    ids=["short", "long-symbols", "quoted", "json-list", "whitespace"],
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


@pytest.mark.parametrize(
    "reference",
    [" reference with spaces", "reference\nother"],
    ids=["leading-space", "multiline"],
)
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
    "document",
    [{}, {"custom": {"nested": [None, {}, [], False, 0, ""]}}],
    ids=["empty-document", "mixed-nested-values"],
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
    ids=[
        "plain-text",
        "malformed-json",
        "blank-value",
        "null-value",
        "empty-list",
        "nan",
        "blank-key",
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


@pytest.mark.parametrize("reference", [None, "  "], ids=["missing", "blank"])
def test_missing_cloud_secret_reference_fails_without_local_fallback(
    managed_service, mock_bloodhound_api, monkeypatch, reference
):
    monkeypatch.setenv("SOURCES__SOURCE__FAKER__CREDENTIALS", "local-credentials")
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
        r
        for r in caplog.records
        if "Cannot prepare Cloud Collection job" in r.getMessage()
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


@pytest.fixture
def bhe_refresh_provider(managed_service, monkeypatch):
    secret_requests = []

    def install(load_secret):
        def retrieve(*, SecretId):
            secret_requests.append(SecretId)
            return load_secret()

        provider = AWSBHECredentials(
            "openhound/bhe",
            AWSSecretsManager(SimpleNamespace(get_secret_value=retrieve)),
        )
        managed_service.client._credential_refresh = provider.refresh
        return secret_requests

    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    return install


def assert_safe_refresh_failure(caplog, interval, expected):
    (failure,) = [
        record
        for record in caplog.records
        if "Cannot refresh BHE credentials" in record.getMessage()
    ]
    assert expected in failure.getMessage()
    assert "openhound/bhe" in failure.getMessage()
    assert all(record.exc_info is None for record in caplog.records)
    assert "private-refresh-token" not in repr(
        [record.__dict__ for record in caplog.records]
    )
    assert f"retrying next poll in {interval} seconds" in caplog.text


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(NoRegionError(), "AWS_DEFAULT_REGION", id="missing-region"),
        pytest.param(
            CredentialRetrievalError(
                provider="custom-process", error_msg="private-refresh-token"
            ),
            "custom-process",
            id="credential-provider",
        ),
    ],
)
def test_cloud_discovery_401_reports_safe_refresh_failure_at_info(
    managed_service,
    mock_bloodhound_api,
    bhe_refresh_provider,
    monkeypatch,
    caplog,
    error,
    expected,
):
    state = mock_bloodhound_api.app.state
    state.collector_job_queue_error_status = 401

    def fail_refresh():
        raise error

    secret_requests = bhe_refresh_provider(fail_refresh)

    def stop_before_next_poll(seconds):
        assert seconds == managed_service.interval
        managed_service.exit = True

    monkeypatch.setattr(scheduler_service.time, "sleep", stop_before_next_poll)
    with caplog.at_level(logging.INFO):
        managed_service.start()

    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_claim_requests == state.collector_job_end_requests == []
    assert managed_service.handoffs == []
    assert managed_service.jobs._pending_cloud_failure is None
    assert secret_requests == ["openhound/bhe"]
    assert_safe_refresh_failure(caplog, managed_service.interval, expected)


def test_cloud_outcome_401_keeps_report_for_shutdown_after_refresh_fails(
    managed_service, mock_bloodhound_api, bhe_refresh_provider, monkeypatch, caplog
):
    state = mock_bloodhound_api.app.state
    job_id = state.collector_job_claim_response["id"]
    managed_service.jobs._pending_cloud_failure = job_id
    state.collector_job_end_statuses = [401]
    secret_requests = bhe_refresh_provider(
        lambda: {"SecretString": '{"token_key":"private-refresh-token"}'}
    )
    report = {
        "job_id": job_id,
        "body": {
            "outcome": "failed",
            "failure_message": "Credential document is invalid",
        },
    }

    def start_shutdown(seconds):
        assert seconds == managed_service.interval
        assert state.collector_job_end_requests == [report], (
            "The first report should get a 401"
        )
        assert managed_service.jobs._pending_cloud_failure == job_id, (
            "Failed credential refresh must retain the outcome for reconciliation"
        )
        managed_service.exit = True

    monkeypatch.setattr(scheduler_service.time, "sleep", start_shutdown)
    with caplog.at_level(logging.INFO):
        managed_service.start()

    assert state.collector_job_end_requests == [report, report], (
        "Shutdown must submit the same retained outcome"
    )
    assert (
        state.collector_job_queue_requests == state.collector_job_claim_requests == []
    )
    assert managed_service.handoffs == []
    assert managed_service.jobs._pending_cloud_failure is None
    assert secret_requests == ["openhound/bhe"]
    assert_safe_refresh_failure(caplog, managed_service.interval, "non-empty token_id")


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
                    "source": {"random": {"node_count": "private-credential-value"}}
                }
            },
            {},
            "could not be resolved; check setting types and required fields",
        ),
        (
            CLAIMED_PARAMS,
            {
                "sources": {
                    "source": {"random": {"node_count": "private-credential-value"}}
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
    monkeypatch.setattr(scheduler_worker.signal, "signal", lambda *args: None)
    monkeypatch.setattr(
        scheduler_worker.dataflow,
        "pipeline",
        lambda extension, output_path: {
            "node_count": dlt.config.get("sources.source.random.node_count", int)
        },
    )
    with (
        caplog.at_level(logging.DEBUG),
        pytest.raises(CloudConfigurationError) as error,
    ):
        _subprocess_collect(
            "faker",
            "collector-job-123",
            params,
            secrets,
            cloud_collection=True,
        )

    future = Future()
    future.set_exception(error.value)
    worker = mock_managed_service.worker
    worker.job_running = "collector-job-123"
    worker.future = future
    mock_managed_service.jobs._handle_completed_job("collector-job-123")

    (request,) = mock_bloodhound_api.app.state.collector_job_end_requests
    assert request["job_id"] == "collector-job-123"
    assert request["body"]["outcome"] == "failed"
    message = request["body"]["failure_message"]
    assert reason in message
    assert message == str(error.value)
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

import logging
import os
import traceback
from types import SimpleNamespace

import dlt
import pytest

from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.configuration import CloudConfigurationError
from openhound.scheduler.worker import _subprocess_collect


@pytest.fixture(autouse=True)
def preserve_test_process_signal_handler(monkeypatch):
    # The worker normally runs in its own process. These tests call it inline.
    monkeypatch.setattr(scheduler_worker.signal, "signal", lambda *args: None)


@pytest.fixture
def synthetic_collector(monkeypatch):
    def install(name):
        collector = SimpleNamespace(name=name, package_version="test", metadata=None)
        monkeypatch.setattr(
            scheduler_worker.CollectorManager,
            "from_entrypoint",
            lambda: SimpleNamespace(collectors=[collector]),
        )

    return install


@pytest.mark.parametrize("fails", [False, True], ids=["success", "failure"])
def test_worker_restores_aws_environment_after_collection(
    monkeypatch, synthetic_collector, tmp_path, fails
):
    worker_environment = {
        "AWS_ACCESS_KEY_ID": "job-access-key",
        "AWS_SECRET_ACCESS_KEY": "job-secret-key",
        "AWS_SESSION_TOKEN": None,
        "AWS_CREDENTIAL_EXPIRATION": None,
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    }
    for key, value in {
        "AWS_ACCESS_KEY_ID": "scheduler-access-key",
        "AWS_SECRET_ACCESS_KEY": "scheduler-secret-key",
        "AWS_SESSION_TOKEN": "scheduler-session-token",
        "AWS_CREDENTIAL_EXPIRATION": "2000-01-01T00:00:00Z",
        "AWS_CONFIG_FILE": str(tmp_path / "scheduler-config"),
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("AWS_SHARED_CREDENTIALS_FILE", raising=False)
    before = dict(os.environ)
    synthetic_collector("aws")
    staged = tmp_path / "staged"
    staged.mkdir()
    monkeypatch.setattr(
        scheduler_worker,
        "tempfile",
        SimpleNamespace(mkdtemp=lambda **kwargs: str(staged)),
    )
    environments_seen = []

    def collect(extension, output_path):
        environments_seen.append(
            {key: os.environ.get(key) for key in worker_environment}
        )
        if fails:
            raise RuntimeError("collection failed")
        return {"collect": []}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", collect)
    arguments = ("aws", "job", {"custom": {"option": "job-value"}}, {}, True)
    if fails:
        with pytest.raises(CloudConfigurationError, match="check worker logs"):
            _subprocess_collect(*arguments, environment=worker_environment)
    else:
        _subprocess_collect(*arguments, environment=worker_environment)

    assert environments_seen == [worker_environment]
    assert dict(os.environ) == before


@pytest.mark.parametrize(
    ("params", "secrets", "reason"),
    [
        pytest.param(
            {"private-key": "private-credential-value"},
            {},
            "flat configuration is not supported",
            id="flat-params",
        ),
        pytest.param(
            {"custom": {"option": "job-value"}},
            {"private-key": "private-credential-value"},
            "flat configuration is not supported",
            id="flat-secrets",
        ),
        pytest.param(
            {},
            {"custom": {"token": "private-credential-value"}},
            "must be a non-empty nested JSON object",
            id="empty-params",
        ),
    ],
)
def test_worker_rejects_invalid_documents_before_loading_extension(
    monkeypatch, caplog, params, secrets, reason
):
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: pytest.fail("invalid job documents reached the extension loader"),
    )

    with pytest.raises(CloudConfigurationError, match=reason) as error:
        _subprocess_collect("example", "job", params, secrets)

    diagnostic = "".join(traceback.format_exception(error.value)) + caplog.text
    assert "private-key" not in diagnostic
    assert "private-credential-value" not in diagnostic


@pytest.mark.parametrize("invalid_document", ["params", "secrets"])
def test_worker_reports_a_safe_reason_when_setting_cannot_be_resolved(
    monkeypatch, synthetic_collector, caplog, invalid_document
):
    params = {"custom": {"limit": 4}}
    secrets = {}
    document = params if invalid_document == "params" else secrets
    document["custom"] = {"limit": "private-credential-value"}
    synthetic_collector("example")
    monkeypatch.setattr(
        scheduler_worker.dataflow,
        "pipeline",
        lambda extension: dlt.config.get("custom.limit", int),
    )

    with pytest.raises(
        CloudConfigurationError,
        match="could not be resolved; check setting types and required fields",
    ) as error:
        _subprocess_collect("example", "job", params, secrets)

    diagnostic = "".join(traceback.format_exception(error.value)) + caplog.text
    assert "private-credential-value" not in diagnostic


@pytest.mark.parametrize("collector_name", ["aws", "other"])
def test_workers_keep_generic_document_validation(collector_name):
    with pytest.raises(CloudConfigurationError, match="nested TOML sections"):
        _subprocess_collect(collector_name, "job", {"flat": "invalid"}, {}, True)


def test_cloud_worker_resolves_nested_configuration_before_pipeline(
    monkeypatch, caplog
):
    collector = SimpleNamespace(
        name="faker",
        dlt_source=SimpleNamespace(section="source", name="random"),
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
            node_count=dlt.config.get("sources.source.random.node_count", int),
            filters=dlt.config.get("sources.source.random.filters", list),
            token=dlt.secrets.get("sources.source.random.credentials.token", str),
        )
        return {"collect": []}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", capture_pipeline)

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        result = _subprocess_collect(
            "faker",
            "collector-job-123",
            {
                "sources": {
                    "source": {"random": {"node_count": 4, "filters": ["one", "two"]}}
                }
            },
            {
                "sources": {
                    "source": {"random": {"credentials": {"token": "secret-value"}}}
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

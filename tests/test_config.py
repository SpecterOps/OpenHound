import dlt
import pytest
from dlt.common.configuration.container import Container
from dlt.common.configuration.exceptions import ConfigValueCannotBeCoercedException
from dlt.common.configuration.providers import ConfigTomlProvider, EnvironProvider
from dlt.common.configuration.specs import PluggableRunContext

from openhound.config import (
    DEFAULT_CLOUD_BHE_POLL_INTERVAL,
    CloudBHEConfig,
    ModeDefaults,
    get_cloud_bhe_config,
    get_mode_defaults,
    is_cloud_collection,
)
from openhound.scheduler.cloud_jobs import CloudJobs
from openhound.scheduler.service import Service
from openhound.scheduler.standard_jobs import StandardJobs


def test_is_cloud_collection_defaults_to_standard(monkeypatch):
    monkeypatch.setattr(dlt.config, "get", lambda field, expected_type: None)

    assert is_cloud_collection() is False


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("true", True),
        ("false", False),
    ],
)
def test_is_cloud_collection_resolves_environment_configuration(
    monkeypatch, value, expected
):
    monkeypatch.setenv("OPENHOUND__MANAGED", value)

    assert is_cloud_collection() is expected


@pytest.mark.parametrize("toml_value", [False, True])
@pytest.mark.parametrize("env_value", [None, "false", "true"])
def test_mode_uses_existing_toml_and_environment_precedence(
    tmp_path, monkeypatch, toml_value, env_value
):
    (tmp_path / "config.toml").write_text(
        f"[openhound]\nmanaged = {str(toml_value).lower()}\n"
    )
    monkeypatch.delenv("OPENHOUND__MANAGED", raising=False)
    if env_value is not None:
        monkeypatch.setenv("OPENHOUND__MANAGED", env_value)
    providers = Container()[PluggableRunContext].providers
    previous = providers.providers
    providers.providers = [EnvironProvider(), ConfigTomlProvider(str(tmp_path))]
    try:
        assert is_cloud_collection() is (
            toml_value if env_value is None else env_value == "true"
        )
    finally:
        providers.providers = previous


@pytest.mark.parametrize(
    ("value", "handler"),
    [(None, StandardJobs), ("false", StandardJobs), ("true", CloudJobs)],
)
def test_service_selects_handler_from_existing_environment_config(
    monkeypatch, value, handler
):
    monkeypatch.delenv("OPENHOUND__MANAGED", raising=False)
    if value is not None:
        monkeypatch.setenv("OPENHOUND__MANAGED", value)
    providers = Container()[PluggableRunContext].providers
    previous = providers.providers
    providers.providers = [EnvironProvider()]
    try:
        service = Service("https://bhe.example", "key", "id", "aws")
        assert isinstance(service.jobs, handler)
        service.worker.close()
    finally:
        providers.providers = previous


def test_is_cloud_collection_rejects_invalid_boolean(monkeypatch):
    monkeypatch.setenv("OPENHOUND__MANAGED", "maybe")

    with pytest.raises(ConfigValueCannotBeCoercedException):
        is_cloud_collection()


def test_get_mode_defaults_selects_mode_specific_log_formats(monkeypatch):
    monkeypatch.setattr("openhound.config.is_cloud_collection", lambda: False)
    standard = get_mode_defaults()

    monkeypatch.setattr("openhound.config.is_cloud_collection", lambda: True)
    cloud = get_mode_defaults()

    assert isinstance(standard, ModeDefaults)
    assert isinstance(cloud, ModeDefaults)
    assert standard is not cloud
    assert standard.log_format == "text"
    assert cloud.log_format == "json"


def test_get_cloud_bhe_config_uses_configured_secret_and_default_interval(
    monkeypatch,
):
    def get(field, expected_type):
        values = {
            "openhound.aws_secrets_manager.secret_name": "production/bhe",
            "openhound.aws_secrets_manager.poll_interval": None,
        }
        return values[field]

    monkeypatch.setattr(dlt.config, "get", get)

    assert get_cloud_bhe_config() == CloudBHEConfig(
        secret_name="production/bhe",
        poll_interval=DEFAULT_CLOUD_BHE_POLL_INTERVAL,
    )


def test_get_cloud_bhe_config_rejects_missing_secret_name(monkeypatch):
    monkeypatch.setattr(dlt.config, "get", lambda field, expected_type: None)

    with pytest.raises(ValueError, match="secret_name"):
        get_cloud_bhe_config()


def test_get_cloud_bhe_config_rejects_non_positive_interval(monkeypatch):
    def get(field, expected_type):
        return "production/bhe" if field.endswith("secret_name") else 0

    monkeypatch.setattr(dlt.config, "get", get)

    with pytest.raises(ValueError, match="between 1 and 599 seconds"):
        get_cloud_bhe_config()


def test_get_cloud_bhe_config_rejects_interval_at_bhe_timeout(monkeypatch):
    def get(field, expected_type):
        return "production/bhe" if field.endswith("secret_name") else 600

    monkeypatch.setattr(dlt.config, "get", get)

    with pytest.raises(ValueError, match="between 1 and 599 seconds"):
        get_cloud_bhe_config()

"""OpenHound Standard Collection and Cloud Collection configuration."""

from dataclasses import dataclass

import dlt


@dataclass(frozen=True)
class ModeDefaults:
    """Configuration defaults that differ between OpenHound modes."""

    log_format: str


@dataclass(frozen=True)
class CloudBHEConfig:
    """Cloud Collection settings for BHE credentials and scheduler polling."""

    secret_name: str
    poll_interval: int


_STANDARD_DEFAULTS = ModeDefaults(log_format="text")
_CLOUD_DEFAULTS = ModeDefaults(log_format="json")
DEFAULT_CLOUD_BHE_POLL_INTERVAL = 30
MAX_CLOUD_BHE_POLL_INTERVAL = 599


def is_cloud_collection() -> bool:
    """Return whether OpenHound is configured to run Cloud Collection.

    The value is resolved on every call so all platform code observes the current
    DLT configuration. Missing configuration defaults to Standard Collection. Invalid
    boolean values raise DLT's configuration coercion error.
    """

    configured = dlt.config.get("openhound.managed", bool)
    return configured if configured is not None else False


def get_mode_defaults() -> ModeDefaults:
    """Return the defaults profile for the configured mode."""

    return _CLOUD_DEFAULTS if is_cloud_collection() else _STANDARD_DEFAULTS


def get_cloud_bhe_config() -> CloudBHEConfig:
    """Return AWS secret and scheduler settings used by Cloud Collection.

    ``openhound.aws_secrets_manager.secret_name`` is deliberately required in
    Cloud Collection: there is no safe default credential source. The scheduler
    cadence defaults to 30 seconds, matching the historical fixed interval.
    """

    secret_name = dlt.config.get("openhound.aws_secrets_manager.secret_name", str)
    if not secret_name:
        raise ValueError(
            "Cloud Collection requires "
            "openhound.aws_secrets_manager.secret_name to be configured"
        )

    poll_interval = dlt.config.get("openhound.aws_secrets_manager.poll_interval", int)
    if poll_interval is None:
        poll_interval = DEFAULT_CLOUD_BHE_POLL_INTERVAL
    if not 0 < poll_interval <= MAX_CLOUD_BHE_POLL_INTERVAL:
        raise ValueError(
            "openhound.aws_secrets_manager.poll_interval must be between 1 and "
            f"{MAX_CLOUD_BHE_POLL_INTERVAL} seconds"
        )

    return CloudBHEConfig(
        secret_name=secret_name,
        poll_interval=poll_interval,
    )

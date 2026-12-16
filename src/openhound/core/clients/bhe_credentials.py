"""Cloud Collection BHE credential retrieval and validation."""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from .aws_secrets_manager import AWSSecretsManager, SecretRetrievalError, SecretValue

logger = logging.getLogger(__name__)


class SecretReader(Protocol):
    def get_secret(self, secret_id: str) -> SecretValue: ...


@dataclass(frozen=True)
class BHECredentials:
    """The HMAC credentials required by the BHE API client."""

    token_key: str
    token_id: str


class InvalidBHECredentialsSecret(ValueError):
    """The configured AWS secret cannot be used for BHE authentication."""


class AWSBHECredentials:
    """Synchronously load BHE credentials from one AWS Secrets Manager secret."""

    def __init__(
        self,
        secret_name: str,
        secrets_manager: SecretReader | None = None,
    ) -> None:
        self.secret_name = secret_name
        self._secrets_manager = secrets_manager or AWSSecretsManager()

    def refresh(self) -> BHECredentials:
        """Fetch and validate the current credentials.

        This intentionally does no background work.  A caller can refresh at
        startup or in response to a 401 and continue its original operation as
        soon as this method returns.
        """
        try:
            return self._load_credentials()
        except Exception as error:
            # BHE request wrappers can replace this exception before the scheduler
            # sees it. Report the safe cause here; the caller owns retry decisions.
            logger.error(
                "Cannot refresh BHE credentials from secret %s: %s.",
                self.secret_name,
                str(error).rstrip(".")
                if isinstance(
                    error, (SecretRetrievalError, InvalidBHECredentialsSecret)
                )
                else f"Unexpected credential reader failure ({type(error).__name__})",
            )
            raise

    def _load_credentials(self) -> BHECredentials:
        secret = self._secrets_manager.get_secret(self.secret_name)
        # TODO: The BHE secret payload format is still in flight. It may be JSON
        # with token_id/token_key fields or an encoded binary value to decode
        # before parsing; keep this conversion boundary easy to adapt.
        if not isinstance(secret, dict):
            raise InvalidBHECredentialsSecret(
                "BHE credentials secret must be a JSON object containing token_id and token_key"
            )

        token_id = secret.get("token_id")
        token_key = secret.get("token_key")
        if not isinstance(token_id, str) or not token_id:
            raise InvalidBHECredentialsSecret(
                "BHE credentials secret must contain a non-empty token_id"
            )
        try:
            UUID(token_id)
        except ValueError:
            raise InvalidBHECredentialsSecret(
                "BHE credentials secret must contain a valid UUID token_id"
            ) from None
        if not isinstance(token_key, str) or not token_key:
            raise InvalidBHECredentialsSecret(
                "BHE credentials secret must contain a non-empty token_key"
            )
        return BHECredentials(token_id=token_id, token_key=token_key)

    def poll_until_available(
        self,
        interval: int,
        *,
        wait_for_shutdown: Callable[[float], bool] | None = None,
    ) -> BHECredentials | None:
        """Keep checking the configured secret until it contains usable credentials."""

        while wait_for_shutdown is None or not wait_for_shutdown(0):
            try:
                return self._load_credentials()
            except Exception as error:  # noqa: BLE001 - bootstrap retries all reader failures
                # AWS errors can be transient, and an absent or not-yet-populated
                # secret is expected while a Cloud Collection deployment is provisioning.
                logger.warning(
                    "Cannot load bootstrap BHE credentials from secret %s: %s. "
                    "Retrying bootstrap retrieval in %s seconds.",
                    self.secret_name,
                    str(error).rstrip(".")
                    if isinstance(
                        error, (SecretRetrievalError, InvalidBHECredentialsSecret)
                    )
                    else f"Unexpected credential reader failure ({type(error).__name__})",
                    interval,
                )
                if wait_for_shutdown is None:
                    time.sleep(interval)
                elif wait_for_shutdown(interval):
                    break
        return None

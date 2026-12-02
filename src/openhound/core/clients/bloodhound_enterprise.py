import base64
import gzip
import hashlib
import json
import logging
import math
import socket
import time
from collections.abc import Callable
from concurrent.futures import CancelledError
from dataclasses import dataclass, field
from enum import Enum
from functools import partial
from pathlib import Path
from typing import Any, BinaryIO, TypeVar
from urllib.parse import quote
from uuid import UUID

import requests

from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound import BloodHound, BloodHoundHTTPError
from openhound.core.clients.models.jobs import (
    ArtifactUploadSession,
    CollectorJob,
    CollectorJobsAvailable,
    JobsAvailable,
    JobsCurrent,
    JobsEnd,
    JobStart,
    ManagementAvailable,
    ManagementOperationResult,
    ManagementOperationStatus,
)

logger = logging.getLogger(__name__)


class JobStatus(str, Enum):
    COMPLETE = "complete"
    FAILED = "failed"


class CloudCollectorJobOutcome(str, Enum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    REQUEUE = "requeue"


CLOUD_JOB_AVAILABLE_CONNECT_TIMEOUT_SECONDS = 10
CLOUD_JOB_AVAILABLE_READ_TIMEOUT_SECONDS = 20
CLOUD_JOB_CLAIM_MAX_ATTEMPTS = 4
CLOUD_JOB_CLAIM_RETRY_DELAY_SECONDS = 2
CLOUD_JOB_CLAIM_CONNECT_TIMEOUT_SECONDS = 10
CLOUD_JOB_CLAIM_READ_TIMEOUT_SECONDS = 20
CLOUD_JOB_LIFECYCLE_CONNECT_TIMEOUT_SECONDS = 10
CLOUD_JOB_LIFECYCLE_READ_TIMEOUT_SECONDS = 20
CLOUD_JOB_END_MAX_ATTEMPTS = 4
CLOUD_JOB_END_RETRY_DELAY_SECONDS = 2
CLOUD_JOB_END_CONNECT_TIMEOUT_SECONDS = 10
CLOUD_JOB_END_READ_TIMEOUT_SECONDS = 120

SUPPORT_BUNDLE_PART_SIZE = 8 * 1024 * 1024  # 8 MiB
SUPPORT_BUNDLE_MAX_RETRIES = 3
SUPPORT_BUNDLE_RETRY_DELAY_SECONDS = 2
SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS = 10
SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS = 120

T = TypeVar("T")
type RequestBody = bytes | BinaryIO | None


@dataclass(frozen=True)
class CollectorJobRequest:
    """One upload attempt with its own immutable credential snapshot."""

    client: BloodHound = field(repr=False)
    path: str
    timeout: tuple[float, float]
    extra_headers: dict[str, str] | None = None

    @property
    def credentials(self) -> tuple[str, str]:
        return self.client.token_key, self.client.token_id

    def __call__(
        self, body: RequestBody, *, before_send: Callable[[], None] | None = None
    ) -> object:
        return self.client.request(
            "POST",
            self.path,
            body=body,
            extra_headers=self.extra_headers,
            timeout=self.timeout,
            before_send=before_send,
        )


type CollectorJobRequestRunner = Callable[
    [Callable[[], CollectorJobRequest], RequestBody], None
]


def _safe_cloud_collection_request_error(error: Exception) -> Exception:
    """Preserve actionable status/type without exposing provider response content."""
    if isinstance(error, BloodHoundHTTPError):
        return BloodHoundHTTPError("Cloud Collection request failed", error.code)
    if isinstance(error, requests.RequestException):
        return type(error)("Cloud Collection request failed")
    return RuntimeError("Cloud Collection request failed")


class BloodHoundEnterprise(BloodHound):
    def __init__(
        self,
        token_key: str,
        token_id: str,
        bhe_uri: str = "http://localhost:8000",
        credential_refresh: Callable[[], BHECredentials] | None = None,
    ) -> None:
        super().__init__(token_key=token_key, token_id=token_id, bhe_uri=bhe_uri)
        self._credential_refresh = credential_refresh

    def request(
        self,
        method: str,
        path: str,
        body: bytes | BinaryIO | None = None,
        extra_headers: dict[str, str] | None = None,
        timeout: tuple[float, float] | None = None,
        *,
        before_attempt: Callable[[], None] | None = None,
    ):
        """Make a BHE request, retrying once after a 401 if refresh is configured."""
        send = partial(
            super().request,
            method=method,
            path=path,
            body=body,
            extra_headers=extra_headers,
            timeout=timeout,
        )

        return self._request_with_credential_refresh(send, body, before_attempt)

    def _request_with_credential_refresh(
        self,
        send: Callable[[], T],
        body: RequestBody,
        before_attempt: Callable[[], None] | None = None,
    ) -> T:
        if before_attempt is not None:
            before_attempt()
        position = (
            body.tell() if body is not None and not isinstance(body, bytes) else None
        )
        credentials = (self.token_key, self.token_id)
        try:
            return send()
        except BloodHoundHTTPError as error:
            if error.code != 401 or self._credential_refresh is None:
                raise

        if body is not None and not isinstance(body, bytes) and position is not None:
            body.seek(position)
        if before_attempt is not None:
            before_attempt()
        if credentials == (self.token_key, self.token_id):
            self.refresh_credentials()
        if before_attempt is not None:
            before_attempt()
        return send()

    def refresh_credentials(self) -> bool:
        """Refresh once when authorized by the caller, returning False if unavailable."""
        if self._credential_refresh is None:
            return False
        logger.info(
            "BHE authentication failed; refreshing Cloud Collection credentials."
        )
        credentials = self._credential_refresh()
        self.token_key = credentials.token_key
        self.token_id = credentials.token_id
        return True

    def _send_cloud_collector_job_request(
        self,
        path: str,
        body: RequestBody,
        timeout: tuple[float, float],
        *,
        extra_headers: dict[str, str] | None = None,
        run_attempt: CollectorJobRequestRunner | None,
    ) -> None:
        if run_attempt is None:
            self.request(
                method="POST",
                path=path,
                body=body,
                extra_headers=extra_headers,
                timeout=timeout,
            )
            return

        def prepare_attempt() -> CollectorJobRequest:
            # Take a credential snapshot after the scheduler's pre-request check.
            client = BloodHound(self.token_key, self.token_id, self.base_uri)
            return CollectorJobRequest(
                client=client,
                path=path,
                extra_headers=extra_headers,
                timeout=timeout,
            )

        # The Cloud Collection handler owns refresh/replay policy for uploads.
        run_attempt(prepare_attempt, body)

    # Standard Collection jobs
    @property
    def jobs_available(self) -> JobsAvailable:
        path = "/api/v2/jobs/available"
        response = self.request(method="GET", path=path)
        return JobsAvailable.model_validate(response.json())

    @property
    def jobs_current(self) -> JobsCurrent:
        path = "/api/v2/jobs/current"
        response = self.request(method="GET", path=path)
        return JobsCurrent.model_validate(response.json())

    def start_job(self, job_id: int) -> JobStart:
        path = "/api/v2/jobs/start"
        body = json.dumps({"id": job_id})
        response = self.request(method="POST", path=path, body=body.encode())
        return JobStart.model_validate(response.json())

    def end_job(self, status: JobStatus, message: str) -> JobsEnd:
        path = "/api/v2/jobs/end"
        payload = {"status": status.value, "message": message}
        job_content = json.dumps(payload)
        response = self.request(method="POST", path=path, body=job_content.encode())
        return JobsEnd.model_validate(response.json())

    # Cloud Collection queue
    def current_cloud_collector_job(
        self, *, before_attempt: Callable[[], None] | None = None
    ) -> CollectorJob | None:
        """Return the authenticated collector's current claim, or None on 404."""
        try:
            response = self.request(
                method="GET",
                path="/api/v2/collie-job-queue/current",
                timeout=(
                    CLOUD_JOB_AVAILABLE_CONNECT_TIMEOUT_SECONDS,
                    CLOUD_JOB_AVAILABLE_READ_TIMEOUT_SECONDS,
                ),
                before_attempt=before_attempt,
            )
        except (BloodHoundHTTPError, requests.RequestException) as error:
            if isinstance(error, BloodHoundHTTPError) and error.code == 404:
                return None
            raise _safe_cloud_collection_request_error(error) from None
        try:
            return CollectorJob.model_validate(response.json()["data"]["job"])
        except (ValueError, TypeError, KeyError):
            raise RuntimeError(
                "Invalid current Cloud Collection job response"
            ) from None

    def available_cloud_collector_jobs(
        self, job_key: str, *, before_attempt: Callable[[], None] | None = None
    ) -> CollectorJobsAvailable:
        """Fetch at most one job, ordered by priority and then creation time."""
        encoded_job_key = quote(f"eq:{job_key}", safe="")
        path = (
            "/api/v2/collie-job-queue/available?limit=1&job_key="
            f"{encoded_job_key}&sort_by=-priority&sort_by=created_at"
        )
        logger.debug(
            "Polling Cloud Collection job queue.",
            extra={"endpoint": path, "job_key": job_key},
        )
        try:
            response = self.request(
                method="GET",
                path=path,
                before_attempt=before_attempt,
                timeout=(
                    CLOUD_JOB_AVAILABLE_CONNECT_TIMEOUT_SECONDS,
                    CLOUD_JOB_AVAILABLE_READ_TIMEOUT_SECONDS,
                ),
            )
        except (BloodHoundHTTPError, requests.RequestException) as error:
            logger.error(
                "Cloud Collection job queue request failed.",
                extra={"endpoint": path, "job_key": job_key},
            )
            raise _safe_cloud_collection_request_error(error) from None
        try:
            return CollectorJobsAvailable.model_validate(response.json())
        except (ValueError, TypeError, KeyError):
            raise RuntimeError("Invalid Cloud Collection queue response") from None

    def claim_cloud_collector_job(
        self, job_id: str, *, before_attempt: Callable[[], None] | None = None
    ) -> CollectorJob:
        """Claim a job, retrying transient request failures."""
        path = f"/api/v2/collie-job-queue/{job_id}/claim"
        for attempt in range(1, CLOUD_JOB_CLAIM_MAX_ATTEMPTS + 1):
            context = {
                "endpoint": path,
                "job_id": job_id,
                "attempt": attempt,
                "max_attempts": CLOUD_JOB_CLAIM_MAX_ATTEMPTS,
            }
            logger.debug("Sending Cloud Collection claim request.", extra=context)
            try:
                response = self.request(
                    method="POST",
                    path=path,
                    before_attempt=before_attempt,
                    timeout=(
                        CLOUD_JOB_CLAIM_CONNECT_TIMEOUT_SECONDS,
                        CLOUD_JOB_CLAIM_READ_TIMEOUT_SECONDS,
                    ),
                )
            except CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - redact provider errors
                retryable = self._is_transient_request_error(
                    error, (requests.ConnectionError, requests.Timeout)
                )
                logger.debug(
                    "Cloud Collection claim request failed.",
                    extra={
                        **context,
                        "retryable": retryable,
                        "status_code": getattr(error, "code", None),
                    },
                )
                if not retryable or attempt == CLOUD_JOB_CLAIM_MAX_ATTEMPTS:
                    raise _safe_cloud_collection_request_error(error) from None
                time.sleep(CLOUD_JOB_CLAIM_RETRY_DELAY_SECONDS)
                continue
            try:
                return CollectorJob.model_validate(response.json()["data"]["job"])
            except (ValueError, TypeError, KeyError):
                raise RuntimeError("Invalid Cloud Collection claim response") from None

        raise AssertionError("Cloud Collection claim retry loop exited unexpectedly.")

    def start_cloud_collector_job(
        self, job_id: str, *, before_attempt: Callable[[], None] | None = None
    ) -> None:
        """Move a claimed job to running."""
        self.request(
            method="POST",
            path=f"/api/v2/collie-job-queue/{job_id}/start",
            before_attempt=before_attempt,
            timeout=(
                CLOUD_JOB_LIFECYCLE_CONNECT_TIMEOUT_SECONDS,
                CLOUD_JOB_LIFECYCLE_READ_TIMEOUT_SECONDS,
            ),
        )

    def heartbeat_cloud_collector_job(
        self, job_id: str, *, before_attempt: Callable[[], None] | None = None
    ) -> None:
        """Renew the claim for a running job."""
        self.request(
            method="POST",
            path=f"/api/v2/collie-job-queue/{job_id}/heartbeat",
            before_attempt=before_attempt,
            timeout=(
                CLOUD_JOB_LIFECYCLE_CONNECT_TIMEOUT_SECONDS,
                CLOUD_JOB_LIFECYCLE_READ_TIMEOUT_SECONDS,
            ),
        )

    def upload_cloud_collector_job_data(
        self,
        collector_job_id: UUID | str,
        data: bytes | BinaryIO,
        content_type: str = "application/json",
        content_encoding: str | None = None,
        *,
        run_attempt: CollectorJobRequestRunner | None = None,
    ) -> None:
        """Upload one data file for a running job before reporting its outcome.

        Media type and encoding must match the supplied file. A custom runner
        sends one signed attempt; its caller owns credential refresh and replay.
        """
        job_id = UUID(str(collector_job_id))
        headers = {"Content-Type": content_type}
        if content_encoding is not None:
            headers["Content-Encoding"] = content_encoding
        self._send_cloud_collector_job_request(
            path=f"/api/v2/collie-job-queue/{job_id}/ingest",
            body=data,
            extra_headers=headers,
            timeout=(10, 120),
            run_attempt=run_attempt,
        )

    def end_cloud_collector_job(
        self,
        job_id: str,
        outcome: CloudCollectorJobOutcome,
        failure_message: str | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        before_attempt: Callable[[], None] | None = None,
    ) -> None:
        """Report a job's final outcome synchronously, retrying transient failures."""
        path = f"/api/v2/collie-job-queue/{job_id}/end"
        payload: dict[str, Any] = {"outcome": outcome.value}
        if failure_message is not None:
            payload["failure_message"] = failure_message
        if metadata is not None:
            payload["metadata"] = metadata
        body = json.dumps(payload).encode()
        # Requeue releases ownership. A lost response must not replay a release
        # against a later claim of the same job by this client identity.
        max_attempts = (
            1
            if outcome == CloudCollectorJobOutcome.REQUEUE
            else CLOUD_JOB_END_MAX_ATTEMPTS
        )
        for attempt in range(1, max_attempts + 1):
            log_context = {
                "job_id": job_id,
                "outcome": outcome.value,
                "attempt": attempt,
                "max_attempts": max_attempts,
            }
            logger.info(
                "Attempting to end Cloud Collection job %s (%s/%s).",
                job_id,
                attempt,
                max_attempts,
                extra=log_context,
            )
            logger.debug(
                "Sending Cloud Collection end-job request.",
                extra={
                    **log_context,
                    "endpoint": path,
                    "has_failure_message": failure_message is not None,
                    "has_metadata": metadata is not None,
                },
            )

            try:
                self.request(
                    method="POST",
                    path=path,
                    body=body,
                    timeout=(
                        CLOUD_JOB_END_CONNECT_TIMEOUT_SECONDS,
                        CLOUD_JOB_END_READ_TIMEOUT_SECONDS,
                    ),
                    before_attempt=before_attempt,
                )
            except CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - redact provider errors
                retryable = self._is_transient_request_error(
                    error,
                    (requests.ConnectionError, requests.Timeout),
                )
                logger.info(
                    "Cloud Collection job %s end attempt failed.",
                    job_id,
                    extra={**log_context, "retryable": retryable},
                )
                logger.debug(
                    "Cloud Collection job end request failed.",
                    extra={
                        **log_context,
                        "retryable": retryable,
                        "status_code": getattr(error, "code", None),
                    },
                )

                if not retryable or attempt == max_attempts:
                    raise _safe_cloud_collection_request_error(error) from None

                logger.debug(
                    "Retrying Cloud Collection job end request in %s seconds.",
                    CLOUD_JOB_END_RETRY_DELAY_SECONDS,
                    extra={
                        **log_context,
                        "retry_delay_seconds": CLOUD_JOB_END_RETRY_DELAY_SECONDS,
                    },
                )
                time.sleep(CLOUD_JOB_END_RETRY_DELAY_SECONDS)
            else:
                logger.info(
                    "Cloud Collection job %s ended successfully.",
                    job_id,
                    extra=log_context,
                )
                return

    def ingest(self, data: str) -> None:
        path = "/api/v2/ingest"
        headers = {
            "Content-Encoding": "gzip",
            "Content-Type": "application/json",
        }
        compressed_data = gzip.compress(data.encode())
        self.request(
            method="POST", path=path, body=compressed_data, extra_headers=headers
        )

    @property
    def management_available(self) -> ManagementAvailable:
        response = self.request(
            method="GET",
            path="/api/v2/clients/management/available",
            timeout=(
                SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
                SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
            ),
        )
        return ManagementAvailable.model_validate(response.json())

    def start_operation(self, operation_id: str) -> ManagementOperationResult:
        response = self._retry_support_bundle_request(
            "start management operation",
            lambda: self.request(
                method="POST",
                path="/api/v2/clients/management/start",
                body=json.dumps({"operation_id": operation_id}).encode(),
                timeout=(
                    SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
                    SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
                ),
            ),
        )
        return ManagementOperationResult.model_validate(response.json())

    def end_operation(
        self, operation_id: str, status: ManagementOperationStatus
    ) -> ManagementOperationResult:
        response = self._retry_support_bundle_request(
            "end management operation",
            lambda: self.request(
                method="POST",
                path="/api/v2/clients/management/end",
                body=json.dumps(
                    {"operation_id": operation_id, "status": status}
                ).encode(),
                timeout=(
                    SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
                    SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
                ),
            ),
        )
        return ManagementOperationResult.model_validate(response.json())

    def create_artifact_upload(
        self, operation_id: str, bundle_path: Path
    ) -> ArtifactUploadSession:
        total_size = bundle_path.stat().st_size

        logger.info("Total size of the support bundle: %s", total_size)
        if total_size <= 0:
            raise ValueError("Support bundle must not be empty.")

        part_size = SUPPORT_BUNDLE_PART_SIZE
        checksum = self._file_checksum(bundle_path)
        response = self._retry_support_bundle_request(
            "create support bundle upload",
            lambda: self.request(
                method="POST",
                path="/api/v2/clients/management/artifacts",
                body=json.dumps(
                    {
                        "operation_id": operation_id,
                        "artifact_type": "support_bundle",
                        "total_size": total_size,
                        "part_size": part_size,
                        "part_count": math.ceil(total_size / part_size),
                        "content_type": "application/zip",
                        "checksum_algorithm": "sha256",
                        "checksum": checksum,
                    }
                ).encode(),
                timeout=(
                    SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
                    SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
                ),
            ),
        )
        return ArtifactUploadSession.model_validate(response.json()["data"])

    def upload_artifact_part(
        self, artifact_id: str, part_number: int, content: bytes
    ) -> None:
        checksum = base64.b64encode(hashlib.sha256(content).digest()).decode("ascii")
        self._retry_support_bundle_request(
            f"upload support bundle part {part_number}",
            lambda: self.request(
                method="POST",
                path=f"/api/v2/clients/management/artifacts/{artifact_id}/parts/{part_number}",
                body=content,
                extra_headers={
                    "Content-Length": str(len(content)),
                    "Content-Type": "application/zip",
                    "Content-Digest": f"sha-256=:{checksum}:",
                },
                timeout=(
                    SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
                    SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
                ),
            ),
        )

    def complete_artifact_upload(self, artifact_id: str, operation_id: str) -> None:
        self._retry_support_bundle_request(
            "complete support bundle upload",
            lambda: self.request(
                method="POST",
                path=f"/api/v2/clients/management/artifacts/{artifact_id}/complete",
                body=json.dumps({"operation_id": operation_id}).encode(),
                timeout=(
                    SUPPORT_BUNDLE_CONNECT_TIMEOUT_SECONDS,
                    SUPPORT_BUNDLE_READ_TIMEOUT_SECONDS,
                ),
            ),
        )

    def upload_support_bundle(self, operation_id: str, bundle_path: Path) -> None:
        """Create an upload session, transfer every ZIP part, then complete it."""
        session = self.create_artifact_upload(operation_id, bundle_path)
        with bundle_path.open("rb") as bundle:
            for part_number in range(1, session.part_count + 1):
                part = bundle.read(session.part_size)
                if not part:
                    raise ValueError(f"Support bundle ended before part {part_number}.")
                self.upload_artifact_part(session.artifact_id, part_number, part)
            if bundle.read(1):
                raise ValueError("Support bundle grew while it was being uploaded.")
        self.complete_artifact_upload(session.artifact_id, operation_id)

    @staticmethod
    def _file_checksum(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as bundle:
            for chunk in iter(lambda: bundle.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    @staticmethod
    def _is_transient_request_error(
        error: Exception,
        retryable_request_errors: tuple[type[requests.RequestException], ...],
    ) -> bool:
        if isinstance(error, retryable_request_errors):
            return True
        return isinstance(error, BloodHoundHTTPError) and error.code in {
            408,
            429,
            500,
            502,
            503,
            504,
        }

    def _retry_support_bundle_request(
        self, description: str, request: Callable[[], T]
    ) -> T:
        for retry in range(SUPPORT_BUNDLE_MAX_RETRIES + 1):
            try:
                return request()
            except Exception as error:
                if not self._is_transient_request_error(
                    error,
                    (requests.RequestException,),
                ):
                    raise
                if retry == SUPPORT_BUNDLE_MAX_RETRIES:
                    raise
                logger.warning(
                    "%s failed transiently; retrying in %s seconds (%s/%s).",
                    description,
                    SUPPORT_BUNDLE_RETRY_DELAY_SECONDS,
                    retry + 1,
                    SUPPORT_BUNDLE_MAX_RETRIES,
                    exc_info=True,
                )
                time.sleep(SUPPORT_BUNDLE_RETRY_DELAY_SECONDS)

        raise AssertionError("Support bundle retry loop exited unexpectedly.")

    def update_client_metadata(self) -> None:
        path = "/api/v2/clients/update"
        try:
            hostname = socket.gethostname()
        except OSError:
            hostname = "unknown"

        if hostname == "unknown":
            ip_address = "unknown"
        else:
            try:
                ip_address = socket.gethostbyname(hostname)
            except OSError:
                ip_address = "unknown"

        payload = {
            "Address": ip_address,
            "Hostname": hostname,
            "Version": self.bhe_version,
        }
        body = json.dumps(payload)

        self.request(method="PUT", path=path, body=body.encode())

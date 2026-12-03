import asyncio
import base64
import gzip
import hashlib
import inspect
import json
import logging
import math
import os
import socket
import ssl
import time
from collections.abc import Awaitable, Callable
from enum import Enum
from pathlib import Path
from typing import Any, BinaryIO, TypeVar
from urllib.parse import quote
from uuid import UUID

import httpx2
import requests
from requests.utils import DEFAULT_CA_BUNDLE_PATH

from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound import (
    BloodHound,
    BloodHoundHTTPError,
    RequestDispatcher,
)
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


class CloudClaimLost(RuntimeError):
    """A heartbeat before or during a request found the claim was revoked."""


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


def _safe_cloud_collection_request_error(error: Exception) -> Exception:
    """Preserve actionable status/type without exposing provider response content."""
    if isinstance(error, BloodHoundHTTPError):
        return BloodHoundHTTPError("Cloud Collection request failed", error.code)
    if isinstance(error, requests.RequestException):
        return type(error)("Cloud Collection request failed")
    return RuntimeError("Cloud Collection request failed")


def _cloud_upload_tls_verify() -> ssl.SSLContext:
    """Honor the CA bundle used by requests for the other BHE endpoints."""
    bundle = (
        os.environ.get("REQUESTS_CA_BUNDLE")
        or os.environ.get("CURL_CA_BUNDLE")
        or DEFAULT_CA_BUNDLE_PATH
    )
    if os.path.isdir(bundle):
        return ssl.create_default_context(capath=bundle)
    return ssl.create_default_context(cafile=bundle)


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
        dispatch: RequestDispatcher | None = None,
    ):
        """Make a BHE request, retrying once after a 401 if refresh is configured."""
        position = (
            body.tell() if body is not None and not isinstance(body, bytes) else None
        )
        if before_attempt is not None:
            before_attempt()
        try:
            return super().request(
                method=method,
                path=path,
                body=body,
                extra_headers=extra_headers,
                timeout=timeout,
                dispatch=dispatch,
            )
        except BloodHoundHTTPError as error:
            if error.code != 401 or self._credential_refresh is None:
                raise

        if body is not None and not isinstance(body, bytes) and position is not None:
            body.seek(position)
        self._refresh_credentials()
        if before_attempt is not None:
            before_attempt()
        return super().request(
            method=method,
            path=path,
            body=body,
            extra_headers=extra_headers,
            timeout=timeout,
            dispatch=dispatch,
        )

    def _refresh_credentials(self) -> bool:
        if self._credential_refresh is None:
            return False
        logger.info(
            "BHE authentication failed; refreshing Cloud Collection credentials."
        )
        credentials = self._credential_refresh()
        self.token_key = credentials.token_key
        self.token_id = credentials.token_id
        return True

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
    def available_cloud_collector_jobs(self, job_key: str) -> CollectorJobsAvailable:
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

    def claim_cloud_collector_job(self, job_id: str) -> CollectorJob:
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
                    timeout=(
                        CLOUD_JOB_CLAIM_CONNECT_TIMEOUT_SECONDS,
                        CLOUD_JOB_CLAIM_READ_TIMEOUT_SECONDS,
                    ),
                )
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

    def start_cloud_collector_job(self, job_id: str) -> None:
        """Move a claimed job to running."""
        self.request(
            method="POST",
            path=f"/api/v2/collie-job-queue/{job_id}/start",
            timeout=(
                CLOUD_JOB_LIFECYCLE_CONNECT_TIMEOUT_SECONDS,
                CLOUD_JOB_LIFECYCLE_READ_TIMEOUT_SECONDS,
            ),
        )

    def heartbeat_cloud_collector_job(self, job_id: str) -> None:
        """Renew the claim for a running job."""
        self.request(
            method="POST",
            path=f"/api/v2/collie-job-queue/{job_id}/heartbeat",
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
    ) -> None:
        """Upload one data file for a running job before reporting its outcome.

        Media type and encoding must match the supplied file.
        """
        headers = {"Content-Type": content_type}
        if content_encoding is not None:
            headers["Content-Encoding"] = content_encoding
        self.request(
            method="POST",
            path=self._cloud_upload_path(collector_job_id),
            body=data,
            extra_headers=headers,
            timeout=(10, 120),
        )

    async def upload_staged_cloud_collector_job_data(
        self,
        job_id: str,
        data: BinaryIO,
        before_dispatch: Callable[[], Awaitable[None] | None],
    ) -> None:
        """Stream a staged file with a cancellable transport and one 401 retry."""
        path = self._cloud_upload_path(job_id)
        url = httpx2.URL(self.base_uri + path)
        position = data.tell()
        length = data.seek(0, os.SEEK_END) - position

        async def chunks():
            while chunk := data.read(1024 * 1024):
                yield chunk

        async def check_claim() -> None:
            check = before_dispatch()
            if inspect.isawaitable(check):
                await check

        proxy = requests.utils.select_proxy(
            str(url), requests.utils.get_environ_proxies(str(url))
        )
        if proxy:
            proxy = requests.utils.prepend_scheme_if_needed(proxy, "http")
        async with httpx2.AsyncClient(
            timeout=httpx2.Timeout(120, connect=10),
            verify=_cloud_upload_tls_verify(),
            proxy=proxy,
            trust_env=False,
        ) as http:
            refreshed = False
            redirects = 0
            while True:
                data.seek(position)
                credentials = self.token_id, self.token_key
                signing = asyncio.create_task(
                    asyncio.to_thread(self._signed_headers, "POST", path, data)
                )
                try:
                    headers = await asyncio.shield(signing)
                except asyncio.CancelledError:
                    # The caller closes data on return. A timeout and a lost claim
                    # can both cancel this task while the signing thread is reading.
                    while not signing.done():
                        try:
                            await asyncio.wait({signing})
                        except asyncio.CancelledError:
                            continue
                    signing.exception()
                    raise
                headers["Content-Length"] = str(length)
                await check_claim()
                if credentials != (self.token_id, self.token_key):
                    # The heartbeat refreshed credentials after we signed this file.
                    continue
                response = await http.post(url, headers=headers, content=chunks())
                if response.is_success:
                    return
                redirect_url = self._staged_upload_redirect(response)
                if redirect_url is not None and redirects < http.max_redirects:
                    url = redirect_url
                    path = url.raw_path.decode("ascii")
                    redirects += 1
                    continue
                if response.status_code == 401:
                    # Finish any concurrent heartbeat refresh before rotating here.
                    await check_claim()
                    if credentials != (self.token_id, self.token_key):
                        # A heartbeat rotated credentials while the POST was in flight.
                        continue
                    if not refreshed and self._refresh_credentials():
                        refreshed = True
                        continue
                raise BloodHoundHTTPError(
                    "Cloud Collection upload failed", response.status_code
                )

    @staticmethod
    def _cloud_upload_path(job_id: UUID | str) -> str:
        return f"/api/v2/collie-job-queue/{UUID(str(job_id))}/ingest"

    @staticmethod
    def _staged_upload_redirect(response: httpx2.Response) -> httpx2.URL | None:
        """Replay signed POSTs only for method-preserving, same-origin redirects."""
        redirect = response.next_request
        if (
            response.status_code in (307, 308)
            and redirect is not None
            and redirect.url.origin == response.url.origin
        ):
            return redirect.url
        return None

    def end_cloud_collector_job(
        self,
        job_id: str,
        outcome: CloudCollectorJobOutcome,
        failure_message: str | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        before_attempt: Callable[[], None] | None = None,
        dispatch: RequestDispatcher | None = None,
    ) -> None:
        """Report a job's final outcome, retrying transient request failures."""
        path = f"/api/v2/collie-job-queue/{job_id}/end"
        payload: dict[str, Any] = {"outcome": outcome.value}
        if failure_message is not None:
            payload["failure_message"] = failure_message
        if metadata is not None:
            payload["metadata"] = metadata
        body = json.dumps(payload).encode()
        for attempt in range(1, CLOUD_JOB_END_MAX_ATTEMPTS + 1):
            log_context = {
                "job_id": job_id,
                "outcome": outcome.value,
                "attempt": attempt,
                "max_attempts": CLOUD_JOB_END_MAX_ATTEMPTS,
            }
            logger.info(
                "Attempting to end Cloud Collection job %s (%s/%s).",
                job_id,
                attempt,
                CLOUD_JOB_END_MAX_ATTEMPTS,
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
                    before_attempt=before_attempt,
                    dispatch=dispatch,
                    timeout=(
                        CLOUD_JOB_END_CONNECT_TIMEOUT_SECONDS,
                        CLOUD_JOB_END_READ_TIMEOUT_SECONDS,
                    ),
                )
            except CloudClaimLost:
                raise
            except Exception as error:  # noqa: BLE001 - redact provider errors
                if isinstance(error, BloodHoundHTTPError) and error.code == 404:
                    logger.info(
                        "Cloud Collection job is no longer actionable; discarding local state.",
                        extra=log_context,
                    )
                    return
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

                if not retryable or attempt == CLOUD_JOB_END_MAX_ATTEMPTS:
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

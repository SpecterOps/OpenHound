"""BHE queue handling for Cloud Collection, the SpecterOps-hosted Enterprise beta."""

import asyncio
import logging
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from typing import Any, BinaryIO
from uuid import UUID

import requests

from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import (
    BloodHoundEnterprise,
    CloudClaimLost,
    CloudCollectorJobOutcome,
)
from openhound.core.clients.models.jobs import CollectorJob
from openhound.scheduler.configuration import CloudConfigurationError, JobEnvironment
from openhound.scheduler.credentials import (
    CredentialPreparationError,
    prepare_job_credentials,
)
from openhound.scheduler.status import SchedulerStatus
from openhound.scheduler.worker import CollectionWorker, Result

logger = logging.getLogger("openhound.scheduler.service")

_CLOUD_JOB_DRAIN_TIMEOUT_SECONDS = 60
_CLOUD_END_MAX_BATCHES = 4
# Allow a transient ingest outage to span several renewals, but stop renewing
# indefinitely when repeated attempts cannot get past the same staged file.
_CLOUD_UPLOAD_RETRY_WINDOW_SECONDS = 30 * 60
HEARTBEAT_INTERVAL = 300  # seconds between renewals of a running claim
_CLAIM_LOST_NOTE = "Local collection stopped after losing its job claim"
_OUTCOME_UNCONFIRMED_NOTE = (
    "Collection finished, but BHE ended or reassigned the job before "
    "confirming /end; outcome unconfirmed"
)


class CloudRuntimeUnavailableError(RuntimeError):
    """Cloud Collection scheduling requires a configured collection runtime."""


class CloudJobProcessingError(RuntimeError):
    """A sanitized Cloud Collection polling failure that can be retried next poll."""


class _UploadRetryWindowExhausted(Exception):
    """The current staged file can no longer be uploaded."""


@dataclass(frozen=True)
class PreparedCloudJob:
    """Validated job and credentials for the Cloud Collection runtime.

    Keep credentials in the in-memory worker handoff; never persist or log them.
    """

    job: CollectorJob = field(repr=False)
    credentials: dict[str, Any] = field(repr=False)
    environment: JobEnvironment = field(default_factory=dict, repr=False)


@dataclass
class PendingCloudEnd:
    """Completion state kept after releasing the worker and its staged files."""

    job_id: str
    failure_message: str | None
    retry_at: float = 0
    retry_delay: float = 30
    failed_batches: int = 0
    failure_stage: str = "running the worker"
    # Set when an /end attempt got no definitive answer. A later 404 then means
    # BHE may already have recorded the outcome, not that the claim was lost.
    end_may_have_committed: bool = False


class CloudJobs:
    """Own claim recovery, worker handoff, and delivery to BHE."""

    def __init__(
        self,
        client: BloodHoundEnterprise,
        worker: CollectionWorker,
        *,
        stopping: Callable[[], bool],
        status: SchedulerStatus | None = None,
        secrets_manager: AWSSecretsManager | None = None,
        cloud_job_runner: Callable[[PreparedCloudJob], None] | None = None,
    ) -> None:
        self.client = client
        self.worker = worker
        self._stopping = stopping
        self.status = status
        self.secrets_manager = secrets_manager or AWSSecretsManager()
        self.cloud_job_runner = cloud_job_runner or self._run_prepared_cloud_job
        self._pending_cloud_claim: str | None = None
        self._pending_cloud_start: PreparedCloudJob | None = None
        self._pending_cloud_failure: str | None = None
        self._pending_cloud_failure_summary = "Credential document is invalid"
        self._drain_deadline: float | None = None
        self._upload_failure: str | None = None
        self._upload_retry_deadline: float | None = None
        self._pending_end: PendingCloudEnd | None = None
        self.next_heartbeat_at: float | None = None

    def on_start(self) -> None:
        """Cloud Collection identities have no client metadata endpoint."""

    @property
    def _has_pending_cloud_job(self) -> bool:
        return (
            self._pending_cloud_claim is not None
            or self._pending_cloud_start is not None
            or self._pending_cloud_failure is not None
        )

    @property
    def _active_job_id(self) -> int | str | None:
        if self._pending_end is not None:
            return self._pending_end.job_id
        return self.worker.job_running

    def poll(self, interval: int) -> None:
        job_id = self._active_job_id
        if job_id is not None:
            assert isinstance(job_id, str)
            if not self._poll_running_job(job_id):
                return

        if not self._stopping() or self._has_pending_cloud_job:
            self._try_poll_cloud_jobs(interval)

    def drain_once(self, interval: int, *, after_poll: bool = False) -> float | None:
        """Resolve existing reservations and finish started work without discovery."""
        if self._has_pending_cloud_job:
            # Reconcile reservations before draining a worker that they may start.
            delay = self._reconcile_during_shutdown(interval, after_poll=after_poll)
            if delay is not None:
                return delay
        job_id = self._active_job_id
        if job_id is None:
            return None
        assert isinstance(job_id, str)
        self._poll_running_job(job_id, shutting_down=True)
        return self.poll_delay(interval) if self._active_job_id is not None else None

    def poll_delay(self, interval: int) -> float:
        remaining = self._heartbeat_delay()
        delay = interval if remaining is None else min(interval, remaining)
        if self._pending_end is not None:
            return min(delay, max(0, self._pending_end.retry_at - time.monotonic()))
        return delay

    def _reconcile_during_shutdown(
        self, interval: int, *, after_poll: bool
    ) -> float | None:
        now = time.monotonic()
        if self._drain_deadline is None:
            self._drain_deadline = now + _CLOUD_JOB_DRAIN_TIMEOUT_SECONDS
            if after_poll:
                # A poll that just ran keeps its usual delay before a retry.
                return min(interval, _CLOUD_JOB_DRAIN_TIMEOUT_SECONDS)
        if now >= self._drain_deadline:
            self._discard_unresolved_cloud_job()
            return None

        self._try_poll_cloud_jobs(interval)
        if self._has_pending_cloud_job:
            return max(0, min(interval, self._drain_deadline - time.monotonic()))
        return None

    def _try_poll_cloud_jobs(self, interval: int) -> None:
        try:
            self._poll_cloud_jobs()
        except CloudRuntimeUnavailableError:
            logger.error("Cloud Collection runtime is unavailable; retrying next poll.")
        except CloudJobProcessingError:
            logger.error(
                "Cloud Collection scheduler poll failed; retrying next poll in %s seconds.",
                interval,
            )

    def _poll_cloud_jobs(self) -> None:
        runner = self._require_cloud_runtime()
        try:
            if self._pending_cloud_failure is not None:
                self._report_cloud_credential_failure(self._pending_cloud_failure)
                return
            prepared = self._pending_cloud_start
            if prepared is None:
                job_id = self._pending_cloud_claim
                if job_id is None:
                    if self._stopping():
                        return
                    available_job = self.check_cloud_collector_jobs()
                    if available_job is None or self._stopping():
                        return
                    job_id = str(available_job.id)
                prepared = self._claim_and_validate_cloud_job(job_id)
                # Keep validated inputs in memory across ambiguous start failures.
                # Repeating BHE's idempotent start also reconciles a job that is
                # already running remotely; re-claiming it would return 409.
                self._pending_cloud_start = prepared
            if prepared is not None:
                runner(prepared)
                self._clear_pending_cloud_start()
                if self.status is not None and self._active_job_id is None:
                    job_id = str(prepared.job.id)
                    if self._pending_cloud_failure != job_id:
                        self.status.release(job_id)
        except Exception:  # noqa: BLE001 - redact Cloud Collection runtime errors
            raise CloudJobProcessingError(
                "Cloud Collection job processing failed"
            ) from None

    def check_cloud_collector_jobs(self) -> CollectorJob | None:
        """Return the first available job from the Cloud Collection queue."""
        logger.info("Checking for new Cloud Collection jobs in BloodHound Enterprise.")
        collector_name = self.worker.collector_name
        available_jobs = self.client.available_cloud_collector_jobs(collector_name)
        for job in available_jobs.data.jobs:
            if job.job_key == collector_name:
                return job
        return None

    def _claim_and_validate_cloud_job(self, job_id: str) -> PreparedCloudJob | None:
        """Claim a Cloud Collection job and validate its credentials."""
        # A timeout can happen after BHE commits the claim. Keep the ID until we
        # reconcile it; discovery no longer lists jobs held by this collector.
        if self.status is not None and self.status.reserve(job_id, "claiming") is None:
            return None
        self._pending_cloud_claim = job_id
        try:
            job = self.client.claim_cloud_collector_job(job_id)
        except BloodHoundHTTPError as error:
            if error.code in (404, 409):
                # An existing claimed job held by this client would return 200.
                self._pending_cloud_claim = None
                if self.status is not None:
                    self.status.release(job_id)
            if error.code == 409:
                logger.debug(
                    "Cloud Collection claim conflict.",
                    extra={"job_id": job_id},
                )
                return None
            raise

        self._validate_cloud_claim(job, job_id)
        if self.status is not None:
            self.status.transition(job_id, "preparing")
        context = {"job_id": job_id}
        logger.info("Job successfully picked up", extra=context)
        try:
            credentials, environment = self._load_cloud_credentials(job)
        except CredentialPreparationError as error:
            logger.error(
                "Cannot prepare Cloud Collection job %s: %s. Reporting this job failed.",
                job_id,
                str(error).rstrip("."),
                extra={
                    **error.context,
                    **context,
                    **(
                        {} if job.job_key == "aws" else {"secret_id": job.secret_key_id}
                    ),
                },
            )
            self._pending_cloud_claim = None
            self._pending_cloud_failure_summary = error.summary
            self._report_cloud_credential_failure(str(job.id))
            return None

        # Secret retrieval may have consumed the remaining lease time.
        self._validate_cloud_claim(job, job_id)
        logger.info("Credential retrieval valid", extra=context)
        return PreparedCloudJob(
            job=job, credentials=credentials, environment=environment
        )

    def _validate_cloud_claim(self, job: CollectorJob, job_id: str) -> None:
        """Check the job identity and lease confirmed by BHE's claim response."""

        # The authenticated claim endpoint confirms the holder. Reclaiming does
        # not renew the lease, so an old response is not enough to permit work.
        lease_expires_at = job.claim_expires_at
        if (
            str(job.id) != job_id
            or job.job_key != self.worker.collector_name
            or job.status != "claimed"
            or job.claimed_by is None
            or job.claimed_at is None
            or lease_expires_at is None
            or lease_expires_at.utcoffset() is None
            or lease_expires_at <= datetime.now(UTC)
        ):
            logger.error(
                "Cloud Collection claim response does not confirm a usable claim.",
                extra={"job_id": job_id},
            )
            raise CloudJobProcessingError(
                "Cloud Collection claim could not be reconciled"
            )

    def _load_cloud_credentials(
        self, job: CollectorJob
    ) -> tuple[dict[str, Any], JobEnvironment]:
        """Retrieve and validate credentials, exposing only a safe failure message."""
        logger.debug(
            "Retrieving Cloud Collection credentials.",
            extra={
                "job_id": str(job.id),
                "provider": "aws.secretsmanager",
                "secret_count": 1,
            },
        )
        try:
            return prepare_job_credentials(job, self.secrets_manager.get_secret)
        except CredentialPreparationError:
            raise
        except CloudConfigurationError as error:
            raise CredentialPreparationError(str(error)) from None
        except Exception as error:  # noqa: BLE001
            # Unexpected readers can expose payloads.
            raise CredentialPreparationError(
                f"Credential secret reader failed ({type(error).__name__})",
                "Credential secret retrieval failed",
            ) from None

    def _report_cloud_credential_failure(self, job_id: str) -> None:
        # Retain the unresolved ID if reporting exhausts its retries. On the next
        # poll retry end, rather than claiming or retrieving another job.
        self._pending_cloud_failure = job_id
        self._end_job(
            job_id,
            self._pending_cloud_failure_summary,
            failure_stage="preparing credentials",
        )
        self._pending_cloud_failure = None
        if self.status is not None:
            self.status.release(job_id)

    def _clear_pending_cloud_start(self) -> None:
        """Discard preparation state once start is confirmed or rejected."""
        self._pending_cloud_claim = None
        self._pending_cloud_start = None

    def _discard_unresolved_cloud_job(self) -> None:
        """Drop local reconciliation state when the shutdown deadline expires."""
        job_id = self._pending_cloud_failure or self._pending_cloud_claim
        if job_id is None and self._pending_cloud_start is not None:
            job_id = str(self._pending_cloud_start.job.id)

        # A request may have committed before its response was lost. BHE owns
        # the job's outcome for any remaining claim.
        logger.warning(
            "Cloud Collection job %s was unresolved at the shutdown deadline; "
            "BHE state is unconfirmed.",
            job_id,
            extra={"job_id": job_id},
        )
        self._clear_pending_cloud_start()
        self._pending_cloud_failure = None
        if self.status is not None and job_id is not None:
            self.status.release(job_id)

    def _require_cloud_runtime(self) -> Callable[[PreparedCloudJob], None]:
        if self.cloud_job_runner is None:
            raise CloudRuntimeUnavailableError(
                "Cloud Collection runtime is required for Cloud Collection scheduling"
            )
        return self.cloud_job_runner

    def _run_prepared_cloud_job(self, prepared: PreparedCloudJob) -> None:
        self.run_claimed_job(
            prepared.job.id,
            prepared.job.params,
            prepared.credentials,
            environment=prepared.environment,
        )

    def run_claimed_job(
        self,
        job_id: str | UUID,
        params: dict[str, Any],
        secrets: dict[str, Any],
        *,
        environment: JobEnvironment | None = None,
    ) -> None:
        """Start a validated Cloud Collection job and submit it to the collection worker."""
        if self._pending_end is not None:
            raise RuntimeError(f"Job {self._pending_end.job_id} is still finalizing")
        self.worker.ensure_idle()
        if isinstance(job_id, UUID):
            job_id = str(job_id)
        logger.info(
            "Starting job %s with collector '%s'.", job_id, self.worker.collector_name
        )
        if not isinstance(job_id, str):
            raise TypeError("Cloud Collection job IDs must be strings")
        attempt = None
        if self.status is not None:
            attempt = self.status.reserve(job_id, "starting")
            if attempt is None:
                return
        try:
            self.client.start_cloud_collector_job(job_id)
        except BloodHoundHTTPError as error:
            if error.code in (404, 409):
                self._clear_pending_cloud_start()
                if self.status is not None:
                    self.status.release(job_id)
            raise
        self._clear_pending_cloud_start()
        logger.info("Cloud Collection job %s started successfully.", job_id)
        self.next_heartbeat_at = time.monotonic() + HEARTBEAT_INTERVAL
        try:
            self.worker.start(
                job_id,
                report_failure=partial(
                    self._finish_job, job_id, failure_stage="starting the worker"
                ),
                params=params,
                secrets=secrets,
                cloud_collection=True,
                environment=environment,
                attempt=attempt,
            )
        finally:
            if self._active_job_id is None:
                self._clear_active_job(job_id)

    def _poll_running_job(self, job_id: str, *, shutting_down: bool = False) -> bool:
        """Return to discovery on normal completion; retry retained work next poll."""
        try:
            self._heartbeat_if_due(job_id)
            if self._pending_end is not None:
                self._report_pending_end(self._pending_end)
            elif self.worker.done:
                self._handle_completed_job(job_id)
            return self._active_job_id is None
        except CloudClaimLost:
            self._resolve_lost_claim(job_id)
        except Exception as error:  # noqa: BLE001 - retain work without logging provider content
            action = "/end" if self._pending_end is not None else "job processing"
            logger.error(
                "Cloud Collection job %s: %s failed%s (%s); will retry %s.",
                job_id,
                action,
                " during shutdown" if shutting_down else "",
                type(error).__name__,
                action,
                extra={
                    "job_id": job_id,
                    "status_code": error.code
                    if isinstance(error, BloodHoundHTTPError)
                    else None,
                },
            )
        return False

    def _heartbeat_if_due(self, job_id: str) -> None:
        if self._heartbeat_delay() != 0:
            return

        try:
            self.client.heartbeat_cloud_collector_job(job_id)
        except Exception as error:  # noqa: BLE001
            # Transient heartbeat failures must not stop collection. BHE's
            # heartbeat only matches a claimed or running job held by this
            # client and answers 404 otherwise; it has no 409 for a claim held
            # elsewhere, and 403 means the caller is not a client.
            if isinstance(error, BloodHoundHTTPError) and error.code == 404:
                raise CloudClaimLost from None
            logger.info(
                "Cloud Collection job %s heartbeat request failed.",
                job_id,
                extra={
                    "job_id": job_id,
                    "error_type": type(error).__name__,
                    "status_code": (
                        error.code if isinstance(error, BloodHoundHTTPError) else None
                    ),
                },
            )
        else:
            logger.info("Cloud Collection job %s heartbeat succeeded.", job_id)
        self.next_heartbeat_at = time.monotonic() + HEARTBEAT_INTERVAL

    def _heartbeat_delay(self) -> float | None:
        if self.next_heartbeat_at is None:
            return None
        return max(0, self.next_heartbeat_at - time.monotonic())

    def _handle_completed_job(self, job_id: str) -> None:
        result, failure = self.worker.completed_result()
        if result is not None and result.output_path is not None:
            if not self._deliver_result(job_id, result):
                return
            failure = self._upload_failure
        self.worker.release(result)
        self._finish_job(
            job_id,
            failure,
            failure_stage=(
                "uploading collection data"
                if self._upload_failure is not None
                else "running the worker"
            ),
        )

    def _deliver_result(self, job_id: str, result: Result) -> bool:
        """Return True when delivery is settled and the job can proceed to /end."""
        if result.job_id != job_id:
            raise ValueError("Cloud Collection result does not match the running job")
        if self._upload_failure is not None:
            return True
        if self.status is not None and result.uploaded_files < len(result.data_files):
            self.status.transition(job_id, "uploading")

        def send_file(data: BinaryIO) -> None:
            asyncio.run(self._upload_file(job_id, data, self._upload_deadline()))
            self._upload_retry_deadline = None

        try:
            if result.uploaded_files < len(result.data_files):
                self._upload_time_remaining(self._upload_deadline())
            delivered = result.deliver_staged_files(send_file)
        except CloudClaimLost:
            raise
        except Exception as error:  # noqa: BLE001 - staging and transport failures share the per-file deadline
            if isinstance(error, BloodHoundHTTPError):
                if error.code in (404, 409):
                    self._abort_cloud_job(job_id)
                    return False
                if 300 <= error.code < 400 or error.code in (400, 401, 403, 415):
                    self._upload_failure = (
                        f"Collector data upload rejected (HTTP {error.code})"
                    )
                    return True

            if (
                not isinstance(error, _UploadRetryWindowExhausted)
                and time.monotonic() < self._upload_deadline()
            ):
                reason = (
                    f"HTTP {error.code}"
                    if isinstance(error, BloodHoundHTTPError)
                    else type(error).__name__
                )
                logger.warning(
                    "Cloud Collection job %s: upload of file %s/%s failed (%s); "
                    "will retry this file.",
                    job_id,
                    result.uploaded_files + 1,
                    len(result.data_files),
                    reason,
                    extra={"job_id": job_id},
                )
                return False
            self._upload_failure = (
                "Collector data upload failed: retry window exhausted"
            )
        else:
            if not delivered:
                self._upload_failure = (
                    "Collector data upload failed: staged file is missing"
                )
        return True

    def _upload_deadline(self) -> float:
        if self._upload_retry_deadline is None:
            self._upload_retry_deadline = (
                time.monotonic() + _CLOUD_UPLOAD_RETRY_WINDOW_SECONDS
            )
        return self._upload_retry_deadline

    @staticmethod
    def _upload_time_remaining(deadline: float) -> float:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _UploadRetryWindowExhausted
        return remaining

    async def _upload_file(self, job_id: str, data: BinaryIO, deadline: float) -> None:
        heartbeat: asyncio.Task[None] | None = None

        async def renew_if_due() -> None:
            nonlocal heartbeat
            if (heartbeat is None or heartbeat.done()) and self._heartbeat_delay() == 0:
                if heartbeat is not None:
                    heartbeat.result()  # Propagate a lost claim before starting another renewal.
                heartbeat = asyncio.create_task(
                    asyncio.to_thread(self._heartbeat_if_due, job_id)
                )
            if heartbeat is not None:
                await asyncio.shield(heartbeat)

        async def check_claim() -> None:
            self._upload_time_remaining(deadline)
            await renew_if_due()
            self._upload_time_remaining(deadline)

        async def send() -> None:
            # The transport owns its timeout even while the monitor awaits a renewal.
            timer = asyncio.timeout(self._upload_time_remaining(deadline))
            try:
                async with timer:
                    await check_claim()
                    await self.client.upload_cloud_collector_job_data(
                        job_id, data, check_claim
                    )
            except TimeoutError:
                if timer.expired():
                    raise _UploadRetryWindowExhausted from None
                raise

        upload = asyncio.create_task(send())
        try:
            while not upload.done():
                await renew_if_due()
                if upload.done():
                    break
                heartbeat_delay = self._heartbeat_delay()
                remaining = self._upload_time_remaining(deadline)
                timeout = (
                    remaining
                    if heartbeat_delay is None
                    else min(heartbeat_delay, remaining)
                )
                await asyncio.wait({upload}, timeout=timeout)
            await upload
        finally:
            if not upload.done():
                upload.cancel()
            await asyncio.gather(upload, return_exceptions=True)
            # A cancelled upload must not leave a renewal changing credentials or
            # reporting claim loss after the scheduler has finalized this job.
            if heartbeat is not None:
                await heartbeat

    def _finish_job(
        self,
        job_id: str,
        failure: str | None,
        *,
        failure_stage: str = "running the worker",
    ) -> None:
        self._pending_end = PendingCloudEnd(
            job_id, failure, failure_stage=failure_stage
        )
        self._report_pending_end(self._pending_end)

    def _report_pending_end(self, pending: PendingCloudEnd) -> None:
        if time.monotonic() < pending.retry_at:
            return
        try:
            acknowledged = self._end_job(
                pending.job_id,
                pending.failure_message,
                failure_stage=pending.failure_stage,
            )
        except CloudClaimLost:
            self._resolve_lost_claim(pending.job_id)
            return
        except Exception:
            pending.failed_batches += 1
            if pending.failed_batches < _CLOUD_END_MAX_BATCHES:
                pending.retry_at = time.monotonic() + pending.retry_delay
                pending.retry_delay = min(2 * pending.retry_delay, HEARTBEAT_INTERVAL)
                raise
            logger.error(
                "Cloud Collection job %s exhausted completion retries; "
                "BHE outcome is unconfirmed. Releasing the slot.",
                pending.job_id,
            )
            self._release_with_aborted(pending.job_id, _OUTCOME_UNCONFIRMED_NOTE)
            return
        if not acknowledged:
            # /end answered 404: BHE no longer has this job claimed by us.
            self._resolve_lost_claim(pending.job_id)
            return
        self._clear_active_job(pending.job_id)

    def _end_job(
        self,
        job_id: str,
        failure_message: str | None,
        *,
        failure_stage: str = "running the worker",
    ) -> bool:
        if self.status is not None:
            self.status.transition(job_id, "finalizing")
        outcome = (
            CloudCollectorJobOutcome.SUCCEEDED
            if failure_message is None
            else CloudCollectorJobOutcome.FAILED
        )
        acknowledged = self.client.end_cloud_collector_job(
            job_id,
            outcome,
            failure_message=failure_message,
            before_attempt=partial(self._heartbeat_if_due, job_id),
            dispatch=partial(self._send_end_request, job_id),
        )
        self.next_heartbeat_at = None
        if acknowledged and self.status is not None:
            self.status.emit(
                "CollectionSucceeded"
                if failure_message is None
                else "CollectionFailed",
                job_id=job_id,
                extension=self.worker.collector_name,
                note=(
                    "Collection completed"
                    if failure_message is None
                    else f"Collection failed while {failure_stage}"
                ),
            )
        return acknowledged

    def _send_end_request(
        self, job_id: str, send: Callable[[], requests.Response]
    ) -> requests.Response:
        pending = self._pending_end
        if pending is not None and pending.job_id != job_id:
            pending = None

        def attempt() -> requests.Response:
            try:
                return send()
            except Exception as error:
                if pending is not None and _end_may_have_committed(error):
                    pending.end_may_have_committed = True
                raise

        if self.next_heartbeat_at is None:
            return attempt()
        # Only the signed HTTP attempt runs off-thread. The scheduler owns
        # credential refresh, claim checks, and the decision to send a retry.
        with ThreadPoolExecutor(max_workers=1) as executor:
            response = executor.submit(attempt)
            try:
                while not response.done():
                    self._heartbeat_if_due(job_id)
                    wait((response,), timeout=self._heartbeat_delay())
            except CloudClaimLost:
                if response.cancel():
                    raise
                # /end is already on the wire, and BHE may have accepted it
                # before the heartbeat saw the job leave our claim. Waiting for
                # its answer is intentional: it decides which Event we emit.
                try:
                    return response.result()
                except Exception:  # noqa: BLE001 - any failed /end leaves the claim lost
                    raise CloudClaimLost from None
            return response.result()

    def _resolve_lost_claim(self, job_id: str) -> None:
        """Release a job BHE no longer holds for us, with one terminal Event."""
        pending = self._pending_end
        if pending is None or not pending.end_may_have_committed:
            self._abort_cloud_job(job_id)
            return
        logger.warning(
            "Cloud Collection job %s left our claim after an unanswered /end; "
            "BHE outcome is unconfirmed.",
            job_id,
        )
        self._release_with_aborted(job_id, _OUTCOME_UNCONFIRMED_NOTE)

    def _abort_cloud_job(self, job_id: str) -> None:
        """Stop local work without reporting an outcome for a claim we no longer own."""
        logger.warning(
            "Cloud Collection job %s claim lost; stopping collection.", job_id
        )
        try:
            if self.worker.future is not None:
                self.worker.abort()
        finally:
            self._release_with_aborted(job_id, _CLAIM_LOST_NOTE)

    def _release_with_aborted(self, job_id: str, note: str) -> None:
        try:
            if self.status is not None:
                self.status.emit(
                    "CollectionAborted",
                    job_id=job_id,
                    extension=self.worker.collector_name,
                    note=note,
                )
        finally:
            self._clear_active_job(job_id)

    def _clear_active_job(self, job_id: str) -> None:
        self.next_heartbeat_at = None
        self._upload_failure = None
        self._upload_retry_deadline = None
        self._pending_end = None
        if self.status is not None:
            self.status.release(job_id)


def _end_may_have_committed(error: Exception) -> bool:
    """Whether an /end attempt failed without a definitive answer from BHE."""
    if isinstance(error, BloodHoundHTTPError):
        return error.code == 504
    return isinstance(error, requests.RequestException)

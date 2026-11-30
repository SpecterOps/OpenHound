"""Claim, run, and report jobs from the managed BHE queue."""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import (
    BloodHoundEnterprise,
    ManagedJobOutcome,
)
from openhound.core.clients.models.jobs import CollectorJob
from openhound.scheduler.configuration import JobEnvironment, ManagedConfigurationError
from openhound.scheduler.credentials import (
    CredentialPreparationError,
    prepare_job_credentials,
)
from openhound.scheduler.status import SchedulerStatus
from openhound.scheduler.worker import CollectionWorker, Result

logger = logging.getLogger("openhound.scheduler.service")

_MANAGED_JOB_DRAIN_TIMEOUT_SECONDS = 60
HEARTBEAT_INTERVAL = (
    300  # seconds; BHE expires managed jobs after 15 minutes without a heartbeat
)
# TODO: Remove this constant and the guard in _send_managed_heartbeat once BHE
# supports managed collector heartbeats. This is deliberately not configurable.
_MANAGED_HEARTBEATS_DISABLED = True


class ManagedRuntimeUnavailableError(RuntimeError):
    """Managed scheduling requires a configured collection runtime."""


class CredentialValidationError(ValueError):
    """A managed job's credential inputs could not be prepared."""

    def __init__(
        self,
        message: str,
        summary: str = "Credential document is invalid",
        **context: Any,
    ):
        super().__init__(message)
        self.summary = summary
        self.context = context


class ManagedJobProcessingError(RuntimeError):
    """A sanitized managed polling failure that can be retried next poll."""


@dataclass(frozen=True)
class PreparedManagedJob:
    """Validated job and credentials for the managed collection runtime.

    Keep credentials in the in-memory worker handoff; never persist or log them.
    """

    job: CollectorJob = field(repr=False)
    credentials: dict[str, Any] = field(repr=False)
    environment: JobEnvironment = field(default_factory=dict, repr=False)


class ManagedJobs:
    def __init__(
        self,
        client: BloodHoundEnterprise,
        worker: CollectionWorker,
        *,
        stopping: Callable[[], bool],
        status: SchedulerStatus | None = None,
        secrets_manager: AWSSecretsManager | None = None,
        managed_job_runner: Callable[[PreparedManagedJob], None] | None = None,
    ) -> None:
        self.client = client
        self.worker = worker
        self._stopping = stopping
        self.status = status
        self.secrets_manager = secrets_manager or AWSSecretsManager()
        self.managed_job_runner = managed_job_runner or self._run_prepared_managed_job
        self._pending_managed_claim: str | None = None
        self._pending_managed_start: PreparedManagedJob | None = None
        self._pending_managed_failure: str | None = None
        self._pending_managed_failure_summary = "Credential document is invalid"
        self._drain_deadline: float | None = None
        self._upload_failure: str | None = None
        self.next_heartbeat_at: float | None = None

    def on_start(self) -> None:
        """Managed identities have no client metadata endpoint."""

    @property
    def _has_pending_managed_job(self) -> bool:
        return (
            self._pending_managed_claim is not None
            or self._pending_managed_start is not None
            or self._pending_managed_failure is not None
        )

    def poll(self, interval: int) -> None:
        job_id = self.worker.job_running
        if job_id is not None:
            assert isinstance(job_id, str)
            if self.worker.done:
                self._try_completion(job_id)
            if self.worker.job_running is not None:
                self._poll_running_job(job_id)
                return

        if not self._stopping() or self._has_pending_managed_job:
            self._try_poll_managed_jobs(interval)

    def _try_poll_managed_jobs(self, interval: int) -> None:
        try:
            self._poll_managed_jobs()
        except ManagedRuntimeUnavailableError:
            logger.error(
                "Managed collection runtime is unavailable; retrying next poll."
            )
        except ManagedJobProcessingError:
            logger.error(
                "Managed scheduler poll failed; retrying next poll in %s seconds.",
                interval,
            )

    def drain_once(self, interval: int, *, after_poll: bool = False) -> float | None:
        """Resolve existing reservations and finish started work without discovery."""
        if self._has_pending_managed_job:
            # Reconcile reservations before draining a worker that they may start.
            delay = self._reconcile_during_shutdown(interval, after_poll=after_poll)
            if delay is not None:
                return delay
        if self.worker.future is None:
            return None
        job_id = self.worker.job_running
        assert isinstance(job_id, str)
        done = self.worker.done
        # During shutdown check the claim before attempting delivery.
        self._poll_running_job(job_id)
        if done and self.worker.future is not None:
            self._try_completion(job_id, shutting_down=True)
        return interval if self.worker.future is not None else None

    def _reconcile_during_shutdown(
        self, interval: int, *, after_poll: bool
    ) -> float | None:
        now = time.monotonic()
        if self._drain_deadline is None:
            self._drain_deadline = now + _MANAGED_JOB_DRAIN_TIMEOUT_SECONDS
            if after_poll:
                # A poll that just ran keeps its usual delay before a retry.
                return min(interval, _MANAGED_JOB_DRAIN_TIMEOUT_SECONDS)
        if now >= self._drain_deadline:
            self._discard_unresolved_managed_job()
            return None

        self._try_poll_managed_jobs(interval)
        if self._has_pending_managed_job:
            return max(0, min(interval, self._drain_deadline - time.monotonic()))
        return None

    def check_managed_collector_jobs(self) -> CollectorJob | None:
        """Return the first available job from the managed collector queue."""
        logger.info("Checking for new managed collector jobs in BloodHound Enterprise.")
        collector_name = self.worker.collector_name
        available_jobs = self.client.available_collector_jobs(collector_name)
        for job in available_jobs.data.jobs:
            if job.job_key == collector_name:
                return job
        return None

    def _report_managed_credential_failure(self, job_id: str) -> None:
        # Retain the unresolved ID if reporting exhausts its retries. On the next
        # poll retry end, rather than claiming or retrieving another job.
        self._pending_managed_failure = job_id
        self._end_job(job_id, self._pending_managed_failure_summary)
        self._pending_managed_failure = None
        if self.status is not None:
            self.status.release(job_id)

    def _load_managed_credentials(
        self, job: CollectorJob
    ) -> tuple[dict[str, Any], JobEnvironment]:
        """Retrieve and validate credentials, exposing only a safe failure message."""
        logger.debug(
            "Retrieving managed collector credentials.",
            extra={
                "job_id": str(job.id),
                "provider": "aws.secretsmanager",
                "secret_count": 1,
            },
        )
        try:
            return prepare_job_credentials(job, self.secrets_manager.get_secret)
        except CredentialPreparationError as error:
            raise CredentialValidationError(
                str(error), error.summary, **error.context
            ) from None
        except ManagedConfigurationError as error:
            raise CredentialValidationError(str(error)) from None
        except Exception as error:  # noqa: BLE001
            # Unexpected readers can expose payloads.
            raise CredentialValidationError(
                f"Credential secret reader failed ({type(error).__name__})",
                "Credential secret retrieval failed",
            ) from None

    def _validate_managed_claim(self, job: CollectorJob, job_id: str) -> None:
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
                "Managed claim response does not confirm a usable claim.",
                extra={"job_id": job_id},
            )
            raise ManagedJobProcessingError("Managed claim could not be reconciled")

    def _claim_and_validate_managed_job(self, job_id: str) -> PreparedManagedJob | None:
        """Claim a managed job and validate its credentials."""
        # A timeout can happen after BHE commits the claim. Keep the ID until we
        # reconcile it; discovery no longer lists jobs held by this collector.
        if self.status is not None and self.status.reserve(job_id, "claiming") is None:
            return None
        self._pending_managed_claim = job_id
        try:
            job = self.client.claim_managed_job(job_id)
        except BloodHoundHTTPError as error:
            if error.code in (404, 409):
                # An existing claimed job held by this client would return 200.
                self._pending_managed_claim = None
                if self.status is not None:
                    self.status.release(job_id)
            if error.code == 409:
                logger.debug(
                    "Managed collector claim conflict.",
                    extra={"job_id": job_id},
                )
                return None
            raise

        self._validate_managed_claim(job, job_id)
        if self.status is not None:
            self.status.transition(job_id, "preparing")
        context = {"job_id": job_id}
        logger.info("Job successfully picked up", extra=context)
        try:
            credentials, environment = self._load_managed_credentials(job)
        except CredentialValidationError as error:
            logger.error(
                "Cannot prepare managed job %s: %s. Reporting this job failed.",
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
            self._pending_managed_claim = None
            self._pending_managed_failure_summary = error.summary
            self._report_managed_credential_failure(str(job.id))
            return None

        # Secret retrieval may have consumed the remaining lease time.
        self._validate_managed_claim(job, job_id)
        logger.info("Credential retrieval valid", extra=context)
        return PreparedManagedJob(
            job=job, credentials=credentials, environment=environment
        )

    def _clear_pending_managed_start(self) -> None:
        """Discard preparation state once start is confirmed or rejected."""
        self._pending_managed_claim = None
        self._pending_managed_start = None

    def _discard_unresolved_managed_job(self) -> None:
        """Drop local reconciliation state when the shutdown deadline expires."""
        job_id = self._pending_managed_failure or self._pending_managed_claim
        if job_id is None and self._pending_managed_start is not None:
            job_id = str(self._pending_managed_start.job.id)

        # A request may have committed before its response was lost. BHE owns
        # the job's outcome and lease-expiry recovery for any remaining claim.
        logger.warning(
            "Managed job %s was unresolved at the shutdown deadline; "
            "BHE state is unconfirmed.",
            job_id,
            extra={"job_id": job_id},
        )
        self._clear_pending_managed_start()
        self._pending_managed_failure = None
        if self.status is not None and job_id is not None:
            self.status.release(job_id)

    def _require_managed_runtime(self) -> Callable[[PreparedManagedJob], None]:
        if self.managed_job_runner is None:
            raise ManagedRuntimeUnavailableError(
                "Managed collection runtime is required for managed scheduling"
            )
        return self.managed_job_runner

    def _run_prepared_managed_job(self, prepared: PreparedManagedJob) -> None:
        self.run_claimed_job(
            prepared.job.id,
            prepared.job.params,
            prepared.credentials,
            environment=prepared.environment,
        )

    def _poll_managed_jobs(self) -> None:
        runner = self._require_managed_runtime()
        try:
            if self._pending_managed_failure is not None:
                self._report_managed_credential_failure(self._pending_managed_failure)
                return
            prepared = self._pending_managed_start
            if prepared is None:
                job_id = self._pending_managed_claim
                if job_id is None:
                    if self._stopping():
                        return
                    available_job = self.check_managed_collector_jobs()
                    if available_job is None or self._stopping():
                        return
                    job_id = str(available_job.id)
                prepared = self._claim_and_validate_managed_job(job_id)
                # Keep validated inputs in memory across ambiguous start failures.
                # Repeating BHE's idempotent start also reconciles a job that is
                # already running remotely; re-claiming it would return 409.
                self._pending_managed_start = prepared
            if prepared is not None:
                runner(prepared)
                self._clear_pending_managed_start()
                if self.status is not None and self.worker.job_running is None:
                    job_id = str(prepared.job.id)
                    if self._pending_managed_failure != job_id:
                        self.status.release(job_id)
        except Exception:  # noqa: BLE001 - redact managed runtime errors
            raise ManagedJobProcessingError(
                "Managed collector job processing failed"
            ) from None

    def run_claimed_job(
        self,
        job_id: str | UUID,
        params: dict[str, Any],
        secrets: dict[str, Any],
        *,
        environment: JobEnvironment | None = None,
    ) -> None:
        """Start a validated managed job and submit it to the collection worker."""
        self.worker.ensure_idle()
        if isinstance(job_id, UUID):
            job_id = str(job_id)
        logger.info(
            "Starting job %s with collector '%s'.", job_id, self.worker.collector_name
        )
        if not isinstance(job_id, str):
            raise TypeError("Managed job IDs must be strings")
        attempt = None
        if self.status is not None:
            attempt = self.status.reserve(job_id, "starting")
            if attempt is None:
                return
        try:
            self.client.start_collector_job(job_id)
        except BloodHoundHTTPError as error:
            if error.code in (404, 409):
                self._clear_pending_managed_start()
                if self.status is not None:
                    self.status.release(job_id)
            raise
        self._clear_pending_managed_start()
        logger.info("Managed collector job %s started successfully.", job_id)
        self.next_heartbeat_at = time.monotonic() + HEARTBEAT_INTERVAL
        try:
            self.worker.start(
                job_id,
                report_failure=lambda message: self._end_job(job_id, message),
                params=params,
                secrets=secrets,
                managed=True,
                environment=environment,
                attempt=attempt,
            )
        finally:
            if self.worker.job_running is None:
                self._clear_active_job(job_id)

    def _end_job(self, job_id: str, failure_message: str | None) -> None:
        if self.status is not None:
            self.status.transition(job_id, "finalizing")
        self.client.end_managed_job(
            job_id,
            (
                ManagedJobOutcome.SUCCEEDED
                if failure_message is None
                else ManagedJobOutcome.FAILED
            ),
            failure_message=failure_message,
        )

    def _try_completion(self, job_id: str, *, shutting_down: bool = False) -> None:
        try:
            self._handle_completed_job(job_id)
        except Exception:  # noqa: BLE001 - redact sensitive errors; retain work for retry
            logger.error(
                "Error reporting completed managed job%s; retaining result for retry.",
                " during shutdown" if shutting_down else "",
            )

    def _handle_completed_job(self, job_id: str) -> None:
        result, failure = self.worker.completed_result()
        if result is not None and result.output_path is not None:
            if not self._deliver_result(job_id, result):
                return
            failure = self._upload_failure
        self._end_job(job_id, failure)
        self.worker.release(result)
        self._clear_active_job(job_id)

    def _deliver_result(self, job_id: str, result: Result) -> bool:
        """Attempt delivery and return whether this job can still be ended."""
        if result.job_id != job_id:
            raise ValueError("Managed collection result does not match the running job")
        if self._upload_failure is not None:
            return True
        if self.status is not None and result.uploaded_files < len(result.data_files):
            self.status.transition(job_id, "uploading")
        try:
            delivered = result.deliver_staged_files(
                lambda data: self.client.upload_collector_job_data(job_id, data)
            )
        except BloodHoundHTTPError as error:
            if error.code in (404, 409):
                self._abort_managed_job(job_id)
                return False
            if error.code not in (400, 401, 403, 415):
                raise
            # Retain the failure across polls if reporting it fails.
            # Response bodies can contain sensitive collected data.
            self._upload_failure = f"Collector data upload rejected (HTTP {error.code})"
        else:
            if not delivered:
                self._upload_failure = (
                    "Collector data upload failed: staged file is missing"
                )
        return True

    def _clear_active_job(self, job_id: str) -> None:
        if self.status is not None:
            self.status.release(job_id)
        self.next_heartbeat_at = None
        self._upload_failure = None

    def _poll_running_job(self, job_id: str) -> None:
        if (
            self.next_heartbeat_at is not None
            and time.monotonic() >= self.next_heartbeat_at
        ):
            self._send_managed_heartbeat(job_id)
            if self.worker.job_running is not None:
                self.next_heartbeat_at = time.monotonic() + HEARTBEAT_INTERVAL

    def _send_managed_heartbeat(self, job_id: str) -> None:
        if _MANAGED_HEARTBEATS_DISABLED:
            return

        try:
            self.client.heartbeat_collector_job(job_id)
        except Exception as error:  # noqa: BLE001
            # Transient heartbeat failures must not stop collection.
            if isinstance(error, BloodHoundHTTPError) and error.code == 404:
                self._abort_managed_job(job_id)
                return
            logger.info(
                "Managed collector job %s heartbeat request failed.",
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
            logger.info("Managed collector job %s heartbeat succeeded.", job_id)

    def _abort_managed_job(self, job_id: str) -> None:
        """Stop local work without reporting an outcome for a claim we no longer own."""
        logger.warning(
            "Managed collector job %s claim lost; stopping collection.", job_id
        )
        try:
            self.worker.abort()
        finally:
            self._clear_active_job(job_id)

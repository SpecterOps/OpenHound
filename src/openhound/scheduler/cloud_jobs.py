"""BHE queue handling for Cloud Collection, the SpecterOps-hosted Enterprise beta."""

import logging
import multiprocessing
import signal
import time
from collections.abc import Callable, Iterator
from concurrent.futures import CancelledError
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from multiprocessing.connection import Connection, wait
from pathlib import Path
from typing import Any, BinaryIO
from uuid import UUID

import requests

from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import (
    BloodHoundEnterprise,
    CloudCollectorJobOutcome,
    CollectorJobRequest,
    CollectorJobRequestRunner,
    RequestBody,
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
HEARTBEAT_INTERVAL = 300  # seconds; BHE's default claim TTL is 15 minutes
_HEARTBEAT_RETRY_INTERVAL = 30
_CREDENTIAL_REFRESH_TIMEOUT = 120


class CloudRuntimeUnavailableError(RuntimeError):
    """Cloud Collection scheduling requires a configured collection runtime."""


class CloudJobProcessingError(RuntimeError):
    """A sanitized Cloud Collection polling failure that can be retried next poll."""


class _CloudClaimLost(CancelledError):
    """Stop delivery and unwind open resources before discarding the job."""


@dataclass(frozen=True)
class PreparedCloudJob:
    """Validated job and credentials for the Cloud Collection runtime.

    Keep credentials in the in-memory worker handoff; never persist or log them.
    """

    job: CollectorJob = field(repr=False)
    credentials: dict[str, Any] = field(repr=False)
    environment: JobEnvironment = field(default_factory=dict, repr=False)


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
        self._pending_worker_failure: tuple[str, str] | None = None
        self._claim_lost = False
        self._claim_unconfirmed = False
        self._job_ended = False
        self._refreshing_credentials = False
        self._drain_deadline: float | None = None
        self._upload_failure: str | None = None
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

    def poll(self, interval: int) -> float:
        if self._poll_started_job():
            return self._heartbeat_delay(interval)

        if not self._stopping() or self._has_pending_cloud_job:
            self._try_poll_cloud_jobs(interval)
        return self._heartbeat_delay(interval)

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

    def drain_once(self, interval: int, *, after_poll: bool = False) -> float | None:
        """Resolve existing reservations and finish started work without discovery."""
        if self._has_pending_cloud_job:
            # Reconcile reservations before draining a worker that they may start.
            delay = self._reconcile_during_shutdown(interval, after_poll=after_poll)
            if delay is not None:
                return delay
        if self._poll_started_job(shutting_down=True):
            return self._heartbeat_delay(interval)
        return None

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

    def check_cloud_collector_jobs(self) -> CollectorJob | None:
        """Return the first available job from the Cloud Collection queue."""
        logger.info("Checking for new Cloud Collection jobs in BloodHound Enterprise.")
        collector_name = self.worker.collector_name
        available_jobs = self.client.available_cloud_collector_jobs(collector_name)
        for job in available_jobs.data.jobs:
            if job.job_key == collector_name:
                return job
        return None

    def _report_cloud_credential_failure(self, job_id: str) -> None:
        # Retain the unresolved ID if reporting exhausts its retries. On the next
        # poll retry end, rather than claiming or retrieving another job.
        self._pending_cloud_failure = job_id
        self._end_job(job_id, self._pending_cloud_failure_summary)
        self._pending_cloud_failure = None
        if self.status is not None:
            self.status.release(job_id)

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
        # the job's outcome and lease-expiry recovery for any remaining claim.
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
                if self.status is not None and self.worker.job_running is None:
                    job_id = str(prepared.job.id)
                    if self._pending_cloud_failure != job_id:
                        self.status.release(job_id)
        except Exception:  # noqa: BLE001 - redact Cloud Collection runtime errors
            raise CloudJobProcessingError(
                "Cloud Collection job processing failed"
            ) from None

    def run_claimed_job(
        self,
        job_id: str | UUID,
        params: dict[str, Any],
        secrets: dict[str, Any],
        *,
        environment: JobEnvironment | None = None,
    ) -> None:
        """Start a validated Cloud Collection job and submit it to the collection worker."""
        self.worker.ensure_idle()
        if self._pending_worker_failure is not None:
            raise RuntimeError("Cloud Collection worker failure is still pending")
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
                params=params,
                secrets=secrets,
                cloud_collection=True,
                environment=environment,
                attempt=attempt,
            )
        finally:
            if self.worker.job_running is None:
                self._clear_active_job(job_id)

    def _end_job(self, job_id: str, failure_message: str | None) -> None:
        if self.status is not None:
            self.status.transition(job_id, "finalizing")
        before_attempt = (
            partial(self._check_claim_before_request, job_id)
            if self.next_heartbeat_at is not None
            else None
        )
        try:
            self.client.end_cloud_collector_job(
                job_id,
                (
                    CloudCollectorJobOutcome.SUCCEEDED
                    if failure_message is None
                    else CloudCollectorJobOutcome.FAILED
                ),
                failure_message=failure_message,
                before_attempt=before_attempt,
                run_refresh=(
                    partial(self._run_credential_refresh, job_id)
                    if self.next_heartbeat_at is not None
                    else None
                ),
            )
        except BloodHoundHTTPError as error:
            if error.code != 404:
                raise
            logger.info(
                "Cloud Collection job %s is no longer actionable; discarding local state.",
                job_id,
            )

    def _poll_started_job(self, *, shutting_down: bool = False) -> bool:
        """Poll collection or finish reporting a stopped worker's failure."""
        pending_failure = self._pending_worker_failure
        job_id = pending_failure[0] if pending_failure else self.worker.job_running
        if job_id is None:
            return False
        assert isinstance(job_id, str)
        try:
            if self._claim_lost:
                self._abort_cloud_job(job_id)
                return False
            if self.worker.done:
                self._handle_completed_job(job_id)
            elif pending_failure is None:
                self._renew_claim_if_due(job_id)
            if self._pending_worker_failure is not None:
                _, failure = self._pending_worker_failure
                self._end_job(job_id, failure)
                self._clear_active_job(job_id)
        except _CloudClaimLost:
            self._abort_cloud_job(job_id)
        except Exception:  # noqa: BLE001 - redact sensitive errors; retain work for retry
            logger.error(
                "Error reporting completed Cloud Collection job%s; will retry.",
                " during shutdown" if shutting_down else "",
            )
        return (
            self.worker.job_running is not None
            or self._pending_worker_failure is not None
        )

    def _handle_completed_job(self, job_id: str) -> None:
        future = self.worker.future
        assert future is not None
        if not future.cancelled() and isinstance(future.exception(), BrokenProcessPool):
            failure = f"Collection worker for '{self.worker.collector_name}' was terminated abruptly"
            logger.error("%s (job %s).", failure, job_id)
            # Keep ownership until BHE confirms completion or rejects the claim.
            # Stop the process group before releasing the staging workspace.
            self.worker.abort()
            self._pending_worker_failure = (job_id, failure)
            # A failed worker is not healthy work. Report its failure without
            # extending the lease indefinitely if BHE cannot accept /end.
            self.next_heartbeat_at = None
            self._claim_unconfirmed = False
            return
        result, failure = self.worker.completed_result()
        if result is not None and result.output_path is not None:
            if not self._deliver_result(job_id, result):
                return
            failure = self._upload_failure
        if not self._job_ended:
            self._end_job(job_id, failure)
            self._job_ended = True
        self.worker.release(result)
        self._clear_active_job(job_id)

    def _deliver_result(self, job_id: str, result: Result) -> bool:
        """Attempt delivery and return whether this job can still be ended."""
        if result.job_id != job_id:
            raise ValueError("Cloud Collection result does not match the running job")
        if self._upload_failure is not None:
            return True
        if self.status is not None and result.uploaded_files < len(result.data_files):
            self.status.transition(job_id, "uploading")

        def upload(data: BinaryIO) -> None:
            position = data.tell()
            credentials = (self.client.token_key, self.client.token_id)
            for attempt in range(2):
                self._check_claim_before_request(job_id)
                try:
                    self.client.upload_cloud_collector_job_data(
                        job_id, data, run_attempt=self._upload_runner(job_id)
                    )
                    return
                except BloodHoundHTTPError as error:
                    if error.code != 401 or attempt:
                        raise
                    # The response may have won the wait at the heartbeat deadline.
                    # Authorize refresh only after resolving a due claim check.
                    self._check_claim_before_request(job_id)
                    if credentials != (self.client.token_key, self.client.token_id):
                        # The due heartbeat already refreshed this identity.
                        data.seek(position)
                        continue
                    if not self.client.refresh_credentials(
                        run_refresh=partial(self._run_credential_refresh, job_id)
                    ):
                        raise
                    data.seek(position)

        try:
            delivered = result.deliver_staged_files(upload)
        except BloodHoundHTTPError as error:
            if error.code in (404, 409):
                self._abort_cloud_job(job_id)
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
        self.next_heartbeat_at = None
        self._upload_failure = None
        self._pending_worker_failure = None
        self._claim_lost = False
        self._claim_unconfirmed = False
        self._job_ended = False
        if self.status is not None:
            self.status.release(job_id)

    def _heartbeat_delay(self, interval: float) -> float:
        if self.next_heartbeat_at is None:
            return interval
        return max(0, min(interval, self.next_heartbeat_at - time.monotonic()))

    def _check_claim_before_request(self, job_id: str) -> None:
        if not self._renew_claim_if_due(job_id):
            raise requests.ConnectionError("Cloud Collection claim check deferred")

    def _renew_claim_if_due(self, job_id: str) -> bool:
        if self._claim_lost:
            raise _CloudClaimLost
        now = time.monotonic()
        if self.next_heartbeat_at is None or now < self.next_heartbeat_at:
            return not self._claim_unconfirmed

        # A credential lookup can itself cross a renewal deadline. Reserve a
        # retry deadline before sending so its supervision cannot recurse here.
        self.next_heartbeat_at = now + _HEARTBEAT_RETRY_INTERVAL
        try:
            self.client.heartbeat_cloud_collector_job(
                job_id,
                run_refresh=partial(self._run_credential_refresh, job_id),
                refresh=not self._refreshing_credentials,
            )
        except _CloudClaimLost:
            raise
        except Exception as error:  # noqa: BLE001
            if isinstance(error, BloodHoundHTTPError) and error.code == 404:
                self._claim_lost = True
                raise _CloudClaimLost from None
            self._claim_unconfirmed = True
            self.next_heartbeat_at = time.monotonic() + _HEARTBEAT_RETRY_INTERVAL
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
            self._claim_unconfirmed = False
            self.next_heartbeat_at = now + HEARTBEAT_INTERVAL
            logger.info("Cloud Collection job %s heartbeat succeeded.", job_id)
        return not self._claim_unconfirmed

    def _run_credential_refresh(
        self, job_id: str, load: Callable[[], BHECredentials]
    ) -> BHECredentials:
        """Bound the whole credential lookup, not just individual socket waits."""
        deadline = time.monotonic() + _CREDENTIAL_REFRESH_TIMEOUT
        self._refreshing_credentials = True
        try:
            with _job_process(_load_credentials, load) as (receiver, finished):
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise requests.Timeout("BHE credential refresh timed out")
                    if finished(min(remaining, self._heartbeat_delay(remaining))):
                        break
                    # Do not recursively refresh if old credentials are rejected.
                    self._renew_claim_if_due(job_id)
                try:
                    credentials = receiver.recv()
                except EOFError:
                    raise RuntimeError("BHE credential refresh exited") from None
                if not isinstance(credentials, BHECredentials):
                    raise RuntimeError("BHE credential refresh failed")  # noqa: TRY004
                return credentials
        finally:
            self._refreshing_credentials = False

    def _upload_runner(self, job_id: str) -> CollectorJobRequestRunner | None:
        if self.next_heartbeat_at is None:
            return None
        return partial(self._run_upload_attempt, job_id)

    def _run_upload_attempt(
        self,
        job_id: str,
        prepare_attempt: Callable[[], CollectorJobRequest],
        body: RequestBody,
    ) -> None:
        # Check again before a credential-refresh replay.
        self._check_claim_before_request(job_id)
        with _completion_request(prepare_attempt(), body) as finished:
            while not finished(self._heartbeat_delay(HEARTBEAT_INTERVAL)):
                self._renew_claim_if_due(job_id)

    def _abort_cloud_job(self, job_id: str) -> None:
        """Stop local work without reporting an outcome for a claim we no longer own."""
        logger.warning(
            "Cloud Collection job %s claim lost; discarding local job.", job_id
        )
        self._claim_lost = True
        if self._pending_worker_failure is None:
            self.worker.abort()
        self._clear_active_job(job_id)


@contextmanager
def _completion_request(
    send: CollectorJobRequest, body: RequestBody
) -> Iterator[Callable[[float], bool]]:
    """Run one request that can be stopped even if socket I/O is blocked."""
    if body is None or isinstance(body, bytes):
        source, position = body, 0
    else:
        # Reopen the staged file in the child so its offset and lifetime are local.
        source, position = Path(body.name), body.tell()
    with _job_process(_send_completion_request, send, source, position) as (
        receiver,
        finished,
    ):
        yield finished
        try:
            outcome = receiver.recv()
        except EOFError:
            raise RuntimeError(
                "Cloud Collection request exited without a response"
            ) from None

    if outcome is None:
        return
    if isinstance(outcome, int):
        raise BloodHoundHTTPError("Cloud Collection request rejected", outcome)
    if outcome == "timeout":
        raise requests.Timeout("Cloud Collection request timed out")
    if outcome == "connection":
        raise requests.ConnectionError("Cloud Collection connection failed")
    raise RuntimeError("Cloud Collection request failed")


@contextmanager
def _job_process(target: Callable, *args) -> Iterator[tuple[Connection, Callable]]:
    """Keep SIGINT scheduler-owned from spawn through cancellation and join."""
    context = multiprocessing.get_context("spawn")
    receiver, sender = context.Pipe(duplex=False)
    with receiver, sender:
        process = context.Process(target=target, args=(*args, sender))
        if hasattr(signal, "pthread_sigmask"):
            mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT})
            try:
                process.start()
            finally:
                signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        else:
            process.start()
        try:
            sender.close()
            yield receiver, lambda timeout: bool(wait([process.sentinel], timeout))
        except BaseException:
            process.kill()
            raise
        finally:
            process.join()
            process.close()


def _load_credentials(load: Callable[[], BHECredentials], sender: Connection) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if hasattr(signal, "pthread_sigmask"):
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT})
    with sender:
        try:
            credentials = load()
        except Exception:  # noqa: BLE001 - never serialize provider exceptions
            sender.send(None)
        else:
            sender.send(credentials)


def _send_completion_request(
    send: CollectorJobRequest,
    body: bytes | Path | None,
    position: int,
    sender: Connection,
) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if hasattr(signal, "pthread_sigmask"):
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT})
    # Forward only status or error type, never response content or credentials.
    with sender:
        try:
            if isinstance(body, Path):
                with body.open("rb") as stream:
                    stream.seek(position)
                    send(stream)
            else:
                send(body)
        except BloodHoundHTTPError as error:
            sender.send(error.code)
        except requests.Timeout:
            sender.send("timeout")
        except requests.ConnectionError:
            sender.send("connection")
        except Exception:  # noqa: BLE001
            sender.send("failed")
        else:
            sender.send(None)

"""BHE client jobs and support-bundle operations for Standard Collection."""

import logging
from datetime import UTC, datetime
from pathlib import Path

import openhound.core.logging as openhound_logging
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import BloodHoundEnterprise, JobStatus
from openhound.core.clients.models.jobs import (
    Job,
    ManagementOperation,
    ManagementOperationStatus,
    ManagementOperationType,
)
from openhound.core.support_bundle import create_support_bundle
from openhound.scheduler.worker import CollectionWorker

logger = logging.getLogger("openhound.scheduler.service")


class StandardJobs:
    """Run and check in on jobs for a Standard Collection BHE client."""

    def __init__(
        self,
        client: BloodHoundEnterprise,
        worker: CollectionWorker,
        log_base_path: Path | None = None,
    ) -> None:
        self.client = client
        self.worker = worker
        self.log_base_path = (
            log_base_path or openhound_logging.logger_override.base_path
        )

    def on_start(self) -> None:
        try:
            self.client.update_client_metadata()
        except Exception:
            logger.exception("Unable to update client metadata.")

    def poll(self, _interval: int) -> None:
        if self.worker.done:
            try:
                self._handle_completed_job()
            except Exception:
                logger.exception(
                    "Error reporting completed job; retaining result for retry."
                )
        if self.worker.job_running is not None:
            self._poll_running_job()
            return
        if self._poll_management():
            return
        try:
            available_job = self.check_jobs()
            if available_job:
                self._start_job(available_job)
        except Exception:
            logger.exception("Error checking for or starting jobs.")

    def drain_once(self, interval: int, *, after_poll: bool = False) -> int | None:
        """Wait for active work and make one final attempt to report its outcome."""
        if self.worker.future is None:
            return None
        if not self.worker.done:
            self._poll_running_job()
            return interval
        try:
            self._handle_completed_job()
        except Exception:
            logger.exception("Unexpected error handling completed job during shutdown.")
            self.worker.release()
        return None

    def check_jobs(self) -> Job | None:
        """Return the earliest due job; BHE also lists jobs scheduled for later."""
        logger.info("Checking for new jobs in BloodHound Enterprise.")
        next_job = min(
            self.client.jobs_available.data,
            key=lambda job: job.execution_time,
            default=None,
        )
        if next_job is None or next_job.execution_time > datetime.now(UTC):
            return None
        logger.info("New job available: %s", next_job.id)
        return next_job

    def _start_job(self, job: Job) -> None:
        self.worker.ensure_idle()
        job_id = job.id
        logger.info(
            "Starting job %s with collector '%s'.", job_id, self.worker.collector_name
        )
        if not isinstance(job_id, int):
            raise TypeError("Standard Collection job IDs must be integers")
        self.client.start_job(job_id)
        self.worker.start(
            job_id,
            report_failure=lambda message: self.client.end_job(
                JobStatus.FAILED, message
            ),
        )

    def _poll_running_job(self) -> None:
        try:
            _ = self.client.jobs_current
        except Exception:
            logger.exception("Error checking in-progress job.")

    def _handle_completed_job(self) -> None:
        result, failure = self.worker.completed_result()
        if failure is None:
            status = JobStatus.COMPLETE
            message = f"Collector '{self.worker.collector_name}' completed successfully"
        else:
            status = JobStatus.FAILED
            message = failure
        try:
            self.client.end_job(status, message)
        except BloodHoundHTTPError as error:
            # BHE returns 404 when the client no longer has an assigned job.
            if error.code != 404:
                raise
            logger.warning(
                "BHE no longer has Standard Collection job %s; releasing the result.",
                self.worker.job_running,
            )
        self.worker.release(result)

    def check_management(self) -> ManagementOperation | None:
        """Return the first pending support-bundle operation, if any."""
        logger.info("Checking for management operations in BloodHound Enterprise.")
        for operation in self.client.management_available.data:
            if (
                operation.type is ManagementOperationType.SUPPORT_BUNDLE
                and operation.status is ManagementOperationStatus.QUEUED
            ):
                return operation
        return None

    def _poll_management(self) -> bool:
        """Return whether a support-bundle request was handled this poll."""
        try:
            operation = self.check_management()
        except Exception:
            logger.exception("Error checking management operations.")
            return False

        if operation is None:
            return False
        try:
            self._send_support_bundle(operation)
        except Exception:
            logger.exception("Error executing management operation.")
        return True

    def _send_support_bundle(self, operation: ManagementOperation) -> None:
        """Claim, upload, and complete a support-bundle operation."""
        bundle_path: Path | None = None
        try:
            self.client.start_operation(operation.id)
            bundle_path = create_support_bundle(
                self.worker.collector_name, self.log_base_path
            )
            self.client.upload_support_bundle(operation.id, bundle_path)
            self.client.end_operation(operation.id, ManagementOperationStatus.SUCCEEDED)
        except Exception:
            logger.exception("Support bundle operation %s failed.", operation.id)
            try:
                self.client.end_operation(
                    operation.id, ManagementOperationStatus.FAILED
                )
            except Exception:
                logger.exception(
                    "Unable to mark management operation %s as failed.", operation.id
                )
            raise
        finally:
            if bundle_path is not None:
                try:
                    bundle_path.unlink(missing_ok=True)
                    bundle_path.parent.rmdir()
                except OSError:
                    logger.exception(
                        "Unable to remove support bundle for operation %s.",
                        operation.id,
                    )

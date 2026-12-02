"""Run both BHE collection modes on one scheduler loop and worker.

``src/scheduler.py`` selects the mode and loads its credentials. Standard
Collection is the default and uses BHE client jobs. Cloud Collection is a
SpecterOps-hosted private beta for enrolled BloodHound Enterprise customers
that uses the BHE collector job queue.
"""

import logging
import signal
import time
from collections.abc import Callable
from pathlib import Path

from openhound.config import is_cloud_collection
from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound_enterprise import BloodHoundEnterprise
from openhound.scheduler.cloud_jobs import CloudJobs, PreparedCloudJob
from openhound.scheduler.standard_jobs import StandardJobs
from openhound.scheduler.status import SchedulerStatus, wait_for_shutdown
from openhound.scheduler.worker import CollectionWorker

logger = logging.getLogger(__name__)

POLL_INTERVAL = 30  # seconds; fixed poll/check-in cadence, must remain below BHE's 600s client-checkin timeout


class Service:
    """Drive the selected job handler through polling and shutdown."""

    def __init__(
        self,
        bhe_uri: str,
        token_key: str,
        token_id: str,
        collector_name: str,
        log_base_path: Path | None = None,
        interval: int = POLL_INTERVAL,
        credential_refresh: Callable[[], BHECredentials] | None = None,
        *,
        cloud_collection: bool | None = None,
        secrets_manager: AWSSecretsManager | None = None,
        cloud_job_runner: Callable[[PreparedCloudJob], None] | None = None,
        status: SchedulerStatus | None = None,
    ):
        self.bhe_uri = bhe_uri
        self.interval = interval
        self.exit = False
        self.client = BloodHoundEnterprise(
            bhe_uri=bhe_uri,
            token_key=token_key,
            token_id=token_id,
            credential_refresh=credential_refresh,
        )

        # Direct callers can omit the mode to use the configured default.
        if cloud_collection is None:
            cloud_collection = is_cloud_collection()
        self.status = status if cloud_collection else None
        self.worker = CollectionWorker(collector_name, self.status)

        self.jobs: StandardJobs | CloudJobs
        if not cloud_collection:
            self.mode_name = "Standard Collection"
            self.jobs = StandardJobs(self.client, self.worker, log_base_path)
        else:
            self.mode_name = "Cloud Collection"
            self.jobs = CloudJobs(
                self.client,
                self.worker,
                stopping=lambda: self._stopping,
                status=self.status,
                secrets_manager=secrets_manager,
                cloud_job_runner=cloud_job_runner,
            )

    @property
    def _stopping(self) -> bool:
        return self.exit or (self.status is not None and self.status.draining)

    def _exit_handler(self, sig: int, frame) -> None:
        self.exit = True
        if isinstance(self.jobs, CloudJobs):
            self.jobs.begin_shutdown()
        if self.status is not None:
            self.status.draining = True
        logger.warning(f"Received signal {sig}, shutting down gracefully.")

    def _poll(self) -> float | None:
        return self.jobs.poll(self.interval)

    def _shutdown(self, *, after_poll: bool = False) -> None:
        """Stop discovery and let the job handler decide when draining is done."""
        self.exit = True
        if self.status is not None:
            self.status.draining = True
        logger.info("Collection service stopping.")
        try:
            # The handler returns the delay before its next drain attempt, or None when done.
            while (
                delay := self.jobs.drain_once(self.interval, after_poll=after_poll)
            ) is not None:
                after_poll = False
                if delay > 0:
                    time.sleep(delay)
        finally:
            self.worker.close()
        logger.info("Collection service stopped.")

    def start(self) -> None:
        signal.signal(signal.SIGINT, self._exit_handler)
        signal.signal(signal.SIGTERM, self._exit_handler)
        logger.info(
            "%s service started, monitoring %s every %s seconds.",
            self.mode_name,
            self.bhe_uri,
            self.interval,
        )
        after_poll = False
        try:
            self.jobs.on_start()
            if self.status is not None:
                self.status.start()
            while not self._stopping:
                delay = self._poll()
                if self._stopping:
                    after_poll = True
                    break
                if delay is None:
                    delay = self.interval
                if self.status is not None:
                    self.status.wait_for_shutdown(delay)
                elif isinstance(self.jobs, CloudJobs):
                    wait_for_shutdown(delay, lambda: self.exit)
                else:
                    time.sleep(delay)
        finally:
            self._shutdown(after_poll=after_poll)

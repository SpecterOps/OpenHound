"""Select a job handler and drive it with a single collection worker."""

import logging
import signal
import time
from collections.abc import Callable
from pathlib import Path

from openhound.config import is_managed
from openhound.core.clients.aws_secrets_manager import AWSSecretsManager
from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound_enterprise import BloodHoundEnterprise
from openhound.scheduler.managed_jobs import ManagedJobs, PreparedManagedJob
from openhound.scheduler.standard_jobs import StandardJobs
from openhound.scheduler.status import SchedulerStatus
from openhound.scheduler.worker import CollectionWorker

logger = logging.getLogger(__name__)

POLL_INTERVAL = 30  # seconds; fixed poll/check-in cadence, must remain below BHE's 600s client-checkin timeout


class Service:
    """Run BHE collection jobs until a shutdown signal arrives."""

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
        managed: bool | None = None,
        secrets_manager: AWSSecretsManager | None = None,
        managed_job_runner: Callable[[PreparedManagedJob], None] | None = None,
        status: SchedulerStatus | None = None,
    ):
        self.bhe_uri = bhe_uri
        self.interval = interval
        self.exit = False
        if managed is None:
            managed = is_managed()
        self.status = status if managed else None
        self.client = BloodHoundEnterprise(
            bhe_uri=bhe_uri,
            token_key=token_key,
            token_id=token_id,
            credential_refresh=credential_refresh,
        )
        self.worker = CollectionWorker(collector_name, self.status)
        self.jobs: ManagedJobs | StandardJobs
        if managed:
            self.jobs = ManagedJobs(
                self.client,
                self.worker,
                stopping=lambda: self._stopping,
                status=self.status,
                secrets_manager=secrets_manager,
                managed_job_runner=managed_job_runner,
            )
        else:
            self.jobs = StandardJobs(self.client, self.worker, log_base_path)

    @property
    def _stopping(self) -> bool:
        return self.exit or (self.status is not None and self.status.draining)

    def _exit_handler(self, sig: int, frame) -> None:
        self.exit = True
        if self.status is not None:
            self.status.draining = True
        logger.warning(f"Received signal {sig}, shutting down gracefully.")

    def _poll(self) -> None:
        self.jobs.poll(self.interval)

    def _shutdown(self, *, after_poll: bool = False) -> None:
        self.exit = True
        if self.status is not None:
            self.status.draining = True
        logger.info("Collection service stopping.")
        try:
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
            f"Service started, monitoring {self.bhe_uri} every {self.interval} seconds."
        )
        after_poll = False
        try:
            self.jobs.on_start()
            if self.status is not None:
                self.status.start()
            while not self._stopping:
                self._poll()
                if self._stopping:
                    after_poll = True
                    break
                if self.status is None:
                    time.sleep(self.interval)
                else:
                    self.status.wait_for_shutdown(self.interval)
        finally:
            self._shutdown(after_poll=after_poll)

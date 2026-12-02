"""Container entry point for the BloodHound Enterprise scheduler."""

import logging
import signal

import dlt

from openhound import config
from openhound.core.clients.bhe_credentials import AWSBHECredentials
from openhound.scheduler.events import SchedulerEvents
from openhound.scheduler.service import POLL_INTERVAL, Service
from openhound.scheduler.status import SchedulerStatus, serve_status

logger = logging.getLogger(__name__)


def start() -> None:
    """Select the mode before loading its credentials and starting the service."""
    if not config.is_cloud_collection():
        _start_standard()
    else:
        _start_cloud_collection()


def _start_standard() -> None:
    """Start Standard Collection with the deployment's configured BHE credentials."""
    bhe_uri = dlt.config["destination.bloodhoundenterprise.url"]
    collector_name = dlt.config["destination.bloodhoundenterprise.collector_name"]
    token_key = dlt.secrets["destination.bloodhoundenterprise.token_key"]
    token_id = dlt.secrets["destination.bloodhoundenterprise.token_id"]
    logger.info("Initializing service for collector '%s'.", collector_name)
    Service(
        bhe_uri=bhe_uri,
        token_key=token_key,
        token_id=token_id,
        collector_name=collector_name,
        interval=POLL_INTERVAL,
        cloud_collection=False,
    ).start()


def _start_cloud_collection() -> None:
    """Bootstrap a SpecterOps-hosted Cloud Collection beta deployment."""
    status = SchedulerStatus()

    def request_shutdown(signum, frame):
        status.request_draining()

    signals = (signal.SIGINT, signal.SIGTERM)
    previous = {sig: signal.signal(sig, request_shutdown) for sig in signals}
    try:
        with SchedulerEvents(status.instance_id) as events:
            status.events = events
            with status.watch_draining(), serve_status(status):
                bhe_uri = dlt.config["destination.bloodhoundenterprise.url"]
                collector_name = dlt.config[
                    "destination.bloodhoundenterprise.collector_name"
                ]
                cloud_config = config.get_cloud_bhe_config()
                credentials = AWSBHECredentials(cloud_config.secret_name)
                current_credentials = credentials.poll_until_available(
                    cloud_config.poll_interval,
                    wait_for_shutdown=status.wait_for_shutdown,
                )
                if current_credentials is None or status.draining:
                    return

                logger.info("Initializing service for collector '%s'.", collector_name)
                Service(
                    bhe_uri=bhe_uri,
                    token_key=current_credentials.token_key,
                    token_id=current_credentials.token_id,
                    collector_name=collector_name,
                    interval=cloud_config.poll_interval,
                    credential_refresh=credentials.refresh,
                    cloud_collection=True,
                    status=status,
                ).start()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    start()

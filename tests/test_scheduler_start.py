import signal
from contextlib import nullcontext
from threading import Event
from unittest.mock import Mock

import scheduler
from openhound.config import CloudBHEConfig
from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.scheduler.service import Service
from openhound.scheduler.status import SchedulerStatus


def test_cloud_collection_loads_aws_secret_before_starting_service(monkeypatch):
    constructed = []
    started = []
    snapshots = []

    class FakeCredentials:
        def __init__(self, secret_name):
            constructed.append(secret_name)

        def poll_until_available(self, interval, *, wait_for_shutdown):
            assert not wait_for_shutdown(0)
            assert interval == 45
            return BHECredentials(token_id="aws-id", token_key="aws-key")

        def refresh(self):
            return BHECredentials(token_id="refreshed-id", token_key="refreshed-key")

    class FakeService:
        def __init__(self, **kwargs):
            started.append(kwargs)

        def start(self):
            started.append("started")

    def serve_status(status):
        snapshots.append(status.snapshot())
        return nullcontext()

    monkeypatch.setattr(scheduler, "serve_status", serve_status)
    monkeypatch.setattr(scheduler.config, "is_cloud_collection", lambda: True)
    monkeypatch.setattr(
        scheduler.config,
        "get_cloud_bhe_config",
        lambda: CloudBHEConfig(secret_name="production/bhe", poll_interval=45),
    )
    monkeypatch.setattr(
        scheduler.dlt,
        "config",
        {
            "destination.bloodhoundenterprise.url": "https://bhe.example",
            "destination.bloodhoundenterprise.collector_name": "collector",
        },
    )
    monkeypatch.setattr(scheduler, "AWSBHECredentials", FakeCredentials)
    monkeypatch.setattr(scheduler, "Service", FakeService)

    scheduler.start()

    assert snapshots[0]["state"] == "initializing"
    assert snapshots[0]["available_slots"] == 0
    assert constructed == ["production/bhe"]
    assert started[0]["bhe_uri"] == "https://bhe.example"
    assert started[0]["token_key"] == "aws-key"
    assert started[0]["token_id"] == "aws-id"
    assert started[0]["collector_name"] == "collector"
    assert started[0]["interval"] == 45
    assert started[0]["cloud_collection"] is True
    assert started[0]["credential_refresh"]() == BHECredentials(
        token_id="refreshed-id", token_key="refreshed-key"
    )
    assert started[1] == "started"


def test_standard_collection_uses_dlt_secrets_without_credential_refresh(monkeypatch):
    started = []

    class FakeService:
        def __init__(self, **kwargs):
            started.append(kwargs)

        def start(self):
            started.append("started")

    def unexpected_aws_credentials(*args, **kwargs):
        raise AssertionError("Standard Collection must not load AWS credentials")

    monkeypatch.setattr(scheduler.config, "is_cloud_collection", lambda: False)
    monkeypatch.setenv("OPENHOUND_POD_NAME", "standard-collector")
    monkeypatch.setenv("OPENHOUND_POD_NAMESPACE", "collection")
    monkeypatch.setenv("OPENHOUND_POD_UID", "pod-uid")
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT_HTTPS", "443")
    publisher = Mock(
        side_effect=AssertionError("Standard Collection started Event publishing")
    )
    monkeypatch.setattr(scheduler, "SchedulerEvents", publisher)
    monkeypatch.setattr(
        scheduler.dlt,
        "config",
        {
            "destination.bloodhoundenterprise.url": "https://bhe.example",
            "destination.bloodhoundenterprise.collector_name": "collector",
        },
    )
    monkeypatch.setattr(
        scheduler.dlt,
        "secrets",
        {
            "destination.bloodhoundenterprise.token_key": "dlt-key",
            "destination.bloodhoundenterprise.token_id": "dlt-id",
        },
    )
    monkeypatch.setattr(scheduler, "AWSBHECredentials", unexpected_aws_credentials)
    monkeypatch.setattr(scheduler, "Service", FakeService)

    scheduler.start()

    publisher.assert_not_called()
    assert started == [
        {
            "bhe_uri": "https://bhe.example",
            "token_key": "dlt-key",
            "token_id": "dlt-id",
            "collector_name": "collector",
            "interval": 30,
            "cloud_collection": False,
        },
        "started",
    ]


def test_service_reports_ready_and_draining(monkeypatch):
    monkeypatch.setattr(signal, "signal", Mock())
    service = Service.__new__(Service)
    service.status = SchedulerStatus()
    service.status.events = Mock()
    service.exit = False
    service.mode_name = "Cloud Collection"
    service.bhe_uri = "https://bhe.example"
    service.interval = 30
    service.worker = Mock()
    service.jobs = Mock()
    service.jobs.drain_once.return_value = None

    draining_reported = Event()

    def emit(reason, **details):
        if reason == "SchedulerDraining":
            draining_reported.set()

    service.status.events.emit.side_effect = emit

    def poll(_):
        service.status.reserve("active-job", "uploading")
        service._exit_handler(signal.SIGTERM, None)
        assert draining_reported.wait(2)
        service.status.release("active-job")
        return 0

    service.jobs.poll.side_effect = poll
    with service.status.watch_draining():
        service.start()

    assert [call.args[0] for call in service.status.events.emit.call_args_list] == [
        "SchedulerReady",
        "SchedulerDraining",
    ]
    assert service.status.events.emit.call_args.kwargs == {"job_id": "active-job"}

import json
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from datetime import UTC, datetime
from functools import partial
from queue import Queue
from threading import Event, Thread
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.request import urlopen

import pytest
import requests

from openhound.scheduler import events
from openhound.scheduler.cloud_jobs import CloudJobs
from openhound.scheduler.status import (
    SchedulerStatus,
    receive_worker_phases,
    report_worker_phase,
    serve_status,
)


def test_status_http_and_process_lifecycle():
    status = SchedulerStatus()
    with serve_status(status, "127.0.0.1", 0) as port:

        def snapshot():
            with urlopen(f"http://127.0.0.1:{port}/status", timeout=3) as response:
                assert response.status == 200
                assert response.headers["Cache-Control"] == "no-store"
                return json.load(response)

        initial = snapshot()
        assert initial == {
            "instance_id": status.instance_id,
            "state": "initializing",
            "capacity": 1,
            "occupied_slots": 0,
            "available_slots": 0,
            "jobs": {},
        }
        assert SchedulerStatus().instance_id != initial["instance_id"]
        status.start()
        assert snapshot()["available_slots"] == 1
        status.reserve("job", "claiming")
        busy = snapshot()
        assert busy["state"] == "busy"
        assert busy["occupied_slots"] == 1
        assert busy["available_slots"] == 0
        status.reserve("job", "claiming")
        assert snapshot() == busy

        status.request_draining()
        draining = snapshot()
        assert draining["state"] == "draining"
        assert draining["instance_id"] == initial["instance_id"]
        assert draining["jobs"] == busy["jobs"]
        status.release("job")
        assert status.reserve("next-job", "claiming") is None
        assert snapshot()["jobs"] == {}
        assert snapshot()["available_slots"] == 0


def test_spawned_worker_phase_events_and_stale_attempts():
    status = SchedulerStatus()
    status.start()
    attempt = status.reserve("job", "starting")
    ctx = multiprocessing.get_context("spawn")
    with ctx.Manager() as manager:
        queue = manager.Queue()
        reader = Thread(target=receive_worker_phases, args=(queue, status))
        reader.start()
        try:
            with ProcessPoolExecutor(mp_context=ctx, max_workers=1) as executor:
                report = partial(report_worker_phase, queue, attempt)
                executor.submit(report, "collecting").result(timeout=10)
                executor.submit(report, "preprocessing").result(timeout=10)
                executor.submit(report, "converting").result(timeout=10)
        finally:
            queue.put(None)
            reader.join(timeout=5)
    assert not reader.is_alive()

    converting = status.snapshot()["jobs"]["job"]
    assert converting["state"] == "converting"
    assert converting["state_since"].endswith("Z")
    status.worker_phase(attempt, "collecting", datetime.now(UTC))
    assert status.snapshot()["jobs"]["job"] == converting
    status.worker_finished(attempt, awaiting_upload=True)
    assert status.snapshot()["jobs"]["job"]["state"] == "awaiting_upload"

    status.release("job")
    status.reserve("job", "starting")
    status.worker_phase(attempt, "preprocessing", datetime.now(UTC))
    status.worker_finished(attempt, awaiting_upload=False)
    assert status.snapshot()["jobs"]["job"]["state"] == "starting"


@pytest.fixture
def event_pod(monkeypatch, tmp_path):
    monkeypatch.delenv("KUBERNETES_SERVICE_PORT_HTTPS", raising=False)
    for name, value in {
        "OPENHOUND_POD_NAME": "collector-0",
        "OPENHOUND_POD_NAMESPACE": "collection",
        "OPENHOUND_POD_UID": "pod-uid",
        "KUBERNETES_SERVICE_HOST": "127.0.0.1",
        "KUBERNETES_SERVICE_PORT": "443",
    }.items():
        monkeypatch.setenv(name, value)
    token = tmp_path / "token"
    token.write_text("first")
    monkeypatch.setattr(events, "SERVICE_ACCOUNT", tmp_path)
    monkeypatch.setattr(events.ssl, "create_default_context", lambda **kwargs: None)
    return token


def test_lifecycle_event_payload_and_rotated_token(monkeypatch, event_pod):
    token = event_pod
    requests = []

    class Connection:
        def __init__(self, *args, **kwargs):
            pass

        def request(self, method, path, *, body, headers):
            requests.append((method, path, json.loads(body), headers))
            token.write_text("rotated")

        def getresponse(self):
            return nullcontext(SimpleNamespace(status=201))

        def close(self):
            pass

    monkeypatch.setattr(events, "HTTPSConnection", Connection)
    timestamp = datetime(2026, 12, 1, tzinfo=UTC)
    with events.SchedulerEvents("instance") as publisher:
        publisher.emit("SchedulerReady")
        publisher.emit("CollectionFailed", job_id="job", extension="aws", at=timestamp)

    first, second = requests
    assert first[:2] == ("POST", "/apis/events.k8s.io/v1/namespaces/collection/events")
    assert first[2]["type"] == "Normal"
    assert first[3]["Authorization"] == "Bearer first"
    assert second[3]["Authorization"] == "Bearer rotated"
    assert second[2]["type"] == "Warning"
    assert second[2]["eventTime"] == "2026-12-01T00:00:00.000000Z"
    assert second[2]["reportingInstance"] == "instance"
    assert second[2]["regarding"] == {
        "apiVersion": "v1",
        "kind": "Pod",
        "name": "collector-0",
        "namespace": "collection",
        "uid": "pod-uid",
    }
    assert second[2]["metadata"]["annotations"] == {
        "openhound.specterops.io/job-id": "job",
        "openhound.specterops.io/extension": "aws",
    }


def test_late_collection_start_and_draining_event():
    status = SchedulerStatus()
    status.events = Mock()
    attempt = status.reserve("fast-job", "starting")
    status.release("fast-job")
    status.reserve("next-job", "starting")
    queue = Queue()
    report_worker_phase(queue, attempt, "collecting", job_id="fast-job")
    queue.put(None)
    receive_worker_phases(queue, status, "aws")
    assert status.snapshot()["jobs"]["next-job"]["state"] == "starting"
    status.request_draining()
    status.release("next-job")
    status.report_draining()
    status.report_draining()
    started, draining = status.events.emit.call_args_list
    assert started.args == ("CollectionStarted",)
    assert started.kwargs["job_id"] == "fast-job"
    assert started.kwargs["extension"] == "aws"
    assert draining.args == ("SchedulerDraining",)
    assert draining.kwargs == {"job_id": "next-job"}


def test_job_events_distinguish_acknowledged_failure_and_claim_loss():
    status = SchedulerStatus()
    status.events = Mock()
    client = Mock()
    worker = Mock(collector_name="aws")
    jobs = CloudJobs(
        client, worker, stopping=lambda: False, status=status, secrets_manager=Mock()
    )
    client.end_cloud_collector_job.side_effect = [requests.Timeout(), True, False, True]
    with pytest.raises(requests.Timeout):
        jobs._report_cloud_credential_failure("failed")
    status.events.emit.assert_not_called()
    jobs._report_cloud_credential_failure("failed")
    jobs._end_job("missing", None)
    jobs._end_job("completed", None)
    jobs._abort_cloud_job("aborted")
    assert [call.args[0] for call in status.events.emit.call_args_list] == [
        "CollectionFailed",
        "CollectionSucceeded",
        "CollectionAborted",
    ]
    assert status.events.emit.call_args_list[0].kwargs["note"] == (
        "Collection failed while preparing credentials"
    )
    worker.abort.assert_called_once_with()


def test_event_api_timeout_denial_and_full_queue_are_best_effort(
    monkeypatch, event_pod, caplog
):
    entered = Event()
    release = Event()
    requests = []

    class Connection:
        def __init__(self, *args, **kwargs):
            pass

        def request(self, *args, **kwargs):
            requests.append(1)
            if len(requests) == 1:
                entered.set()
                release.wait(2)
                raise TimeoutError("secret response details")

        def getresponse(self):
            return nullcontext(SimpleNamespace(status=403))

        def close(self):
            pass

    monkeypatch.setattr(events, "HTTPSConnection", Connection)
    with events.SchedulerEvents("instance") as publisher:
        publisher.emit("SchedulerReady")
        try:
            assert entered.wait(2)
            for _ in range(70):
                publisher.emit("CollectionStarted")
            assert publisher.queue.full()
            assert publisher.dropped.is_set()
        finally:
            release.set()
    assert len(requests) == 65
    assert "Scheduler Event dropped" in caplog.text
    assert "secret response details" not in caplog.text


def test_no_pod_identity_disables_event_publishing(monkeypatch):
    for name in ("OPENHOUND_POD_NAME", "OPENHOUND_POD_NAMESPACE", "OPENHOUND_POD_UID"):
        monkeypatch.delenv(name, raising=False)
    with events.SchedulerEvents("instance") as publisher:
        publisher.emit("SchedulerReady")
        assert publisher.thread is None
        assert publisher.queue.empty()

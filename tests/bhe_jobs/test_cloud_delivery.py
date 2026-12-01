import base64
import hmac
import json
from concurrent.futures import Future
from concurrent.futures.process import BrokenProcessPool
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from threading import Event, Thread
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
import requests

from openhound.core.clients import bloodhound_enterprise
from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import ManagedJobOutcome
from openhound.core.models.graph import Graph
from openhound.scheduler import cloud_jobs
from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.configuration import CloudConfigurationError
from openhound.scheduler.status import SchedulerStatus
from openhound.scheduler.worker import (
    ExtensionNotFoundError,
    Result,
    _subprocess_collect,
)

from .helpers import DATA_ROOT, FakeClock


def test_cloud_worker_failure_ends_job_failed(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    future = Future()
    future.set_exception(RuntimeError("worker error"))
    monkeypatch.setattr(
        service.worker.executor, "submit", lambda *args, **kwargs: future
    )

    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service._poll()

    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == []
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {
            "job_id": "collector-job-123",
            "body": {
                "outcome": "failed",
                "failure_message": "Unexpected error while running 'openhound-faker' collector",
            },
        }
    ]


@pytest.mark.parametrize(
    ("end_statuses", "heartbeat_statuses", "crosses_deadline", "expected_requests"),
    [
        ([200], [], True, ["end"]),
        ([500, 404], [200], True, ["end", "heartbeat", "end"]),
        ([500, 200], [200], True, ["end", "heartbeat", "end"]),
        ([500, 200], [], False, ["end", "end"]),
        ([404], [], True, ["end"]),
        ([500], [404], True, ["end", "heartbeat"]),
    ],
    ids=[
        "accepted",
        "end-lost",
        "renewed",
        "not-due",
        "end-not-found",
        "heartbeat-lost",
    ],
)
def test_cloud_reports_worker_crash_synchronously(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    end_statuses,
    heartbeat_statuses,
    crosses_deadline,
    expected_requests,
):
    service = mock_managed_service
    job_id = "collector-job-123"
    state = mock_bloodhound_api.app.state
    state.collector_job_end_statuses = end_statuses.copy()
    state.collector_job_heartbeat_statuses = heartbeat_statuses.copy()
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    executor = service.worker.executor
    events = []

    def shutdown(*, wait, cancel_futures):
        assert wait and cancel_futures
        events.append("shutdown")

    monkeypatch.setattr(executor, "shutdown", shutdown)
    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_exception(BrokenProcessPool("worker crashed"))

    def unexpected_background_request(*args):
        pytest.fail("/end must run synchronously")

    monkeypatch.setattr(cloud_jobs, "_upload_request", unexpected_background_request)
    send = requests.request

    def send_request(method, url, **kwargs):
        if url.endswith("/end"):
            assert service.worker.done
            assert events == ["shutdown"]
            assert kwargs["timeout"] == (10, 120)
            if crosses_deadline and not state.collector_job_end_requests:
                # The deadline passes while the first /end is in flight.
                clock.now += 2
        return send(method, url, **kwargs)

    monkeypatch.setattr(requests, "request", send_request)
    deadline = service.jobs.next_heartbeat_at
    if crosses_deadline:
        clock.now = deadline - 1
    service._poll()

    assert service.jobs.next_heartbeat_at is None
    assert service.worker.executor is not executor
    clock.now = deadline * 3
    service._poll()
    service._shutdown()

    assert state.managed_events == expected_requests
    assert state.collector_job_end_requests == [
        {
            "job_id": job_id,
            "body": {
                "outcome": "failed",
                "failure_message": "Collection worker for 'openhound-faker' was terminated abruptly",
            },
        }
    ] * expected_requests.count("end")
    assert not state.collector_job_end_statuses
    assert not state.collector_job_heartbeat_statuses
    assert state.collector_job_start_requests == [(job_id, b"")]


@pytest.mark.parametrize("failure_type", [RuntimeError, BrokenProcessPool])
@pytest.mark.parametrize("heartbeat_status", [200, 404], ids=["renewed", "lost"])
def test_worker_failure_checks_due_claim_before_end(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    failure_type,
    heartbeat_status,
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service.worker.future.set_exception(failure_type("worker failed"))
    state.collector_job_heartbeat_statuses = [heartbeat_status]
    cancellations = []
    abort = service.worker.abort

    def cancel():
        cancellations.append(True)
        abort()

    monkeypatch.setattr(service.worker, "abort", cancel)
    clock.now = 300
    service._poll()

    assert state.managed_events == (
        ["heartbeat", "end"] if heartbeat_status == 200 else ["heartbeat"]
    )
    assert cancellations == ([] if heartbeat_status == 200 else [True])
    if heartbeat_status == 200:
        assert state.collector_job_end_requests[0]["body"]["outcome"] == "failed"
    assert service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


@pytest.mark.parametrize("heartbeat_status", [200, 404], ids=["renewed", "lost"])
def test_worker_failure_retains_inconclusive_claim_check(
    mock_managed_service, mock_bloodhound_api, monkeypatch, heartbeat_status
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    state.collector_job_heartbeat_statuses = [503, heartbeat_status]
    clock.now = 300
    service._poll()
    assert service.jobs._claim_unconfirmed
    service.worker.future.set_exception(RuntimeError("worker failed"))
    refreshes = []

    def refresh():
        refreshes.append(True)
        return BHECredentials("new-key", "new-id")

    service.client._credential_refresh = refresh
    state.collector_job_end_statuses = [401, 200]
    service._poll()
    assert state.managed_events == ["heartbeat"]
    assert service.jobs._claim_unconfirmed
    assert service.jobs.next_heartbeat_at == 330
    assert not refreshes
    assert service.worker.job_running == "collector-job-123"

    clock.now = 330
    service._poll()
    assert state.managed_events == (
        ["heartbeat", "heartbeat", "end", "end"]
        if heartbeat_status == 200
        else ["heartbeat", "heartbeat"]
    )
    assert refreshes == ([True] if heartbeat_status == 200 else [])
    assert service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


@pytest.mark.parametrize("heartbeat_status", [200, 404], ids=["renewed", "lost"])
def test_worker_failure_checks_due_claim_before_end_authentication_replay(
    mock_managed_service, mock_bloodhound_api, monkeypatch, heartbeat_status
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service.worker.future.set_exception(BrokenProcessPool("worker failed"))
    state.collector_job_end_statuses = [401, 200]
    state.collector_job_heartbeat_statuses = [heartbeat_status]
    send = requests.request

    def send_request(method, url, **kwargs):
        response = send(method, url, **kwargs)
        if url.endswith("/end"):
            clock.now = 300
        return response

    def refresh():
        state.managed_events.append("refresh")
        return BHECredentials("new-key", "new-id")

    monkeypatch.setattr(requests, "request", send_request)
    service.client._credential_refresh = refresh
    clock.now = 299
    service._poll()

    assert state.managed_events == (
        ["end", "heartbeat", "refresh", "end"]
        if heartbeat_status == 200
        else ["end", "heartbeat"]
    )
    assert service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


def test_failed_due_heartbeat_does_not_authorize_upload_refresh(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    graph = output / "graph.json"
    graph.write_text(Graph(graph={}).model_dump_json())
    result = Result({}, job_id, output, [graph])
    service.worker.future.set_result(result)
    state = mock_bloodhound_api.app.state
    state.managed_ingest_statuses = [401]
    state.collector_job_heartbeat_statuses = [503, 404]
    refreshes = []
    service.client._credential_refresh = lambda: refreshes.append(True)
    upload = service.client.upload_collector_job_data

    def upload_at_deadline(*args, **kwargs):
        try:
            return upload(*args, **kwargs)
        finally:
            clock.now = 300

    monkeypatch.setattr(service.client, "upload_collector_job_data", upload_at_deadline)
    clock.now = 299
    service._poll()
    assert not refreshes
    assert result.uploaded_files == 0
    assert output.exists()
    assert state.managed_events == ["ingest", "heartbeat"]
    # The failed check remains pending even on a poll before its retry deadline.
    service._poll()
    assert state.managed_events == ["ingest", "heartbeat"]
    clock.now = 330
    service._poll()
    assert state.managed_events == ["ingest", "heartbeat", "heartbeat"]
    assert not refreshes
    assert not output.exists()
    assert service.worker.job_running is None


def test_accepted_end_is_not_resent_after_local_release_failure(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    job_id = "collector-job-123"
    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_result(Result({}, job_id))
    with monkeypatch.context() as patch:
        patch.setattr(
            service.worker, "release", lambda result: (_ for _ in ()).throw(OSError())
        )
        service._poll()
    service._poll()
    assert mock_bloodhound_api.app.state.managed_events == ["end"]
    assert service.worker.job_running is None


def test_cloud_completion_fails_job_when_remaining_staged_file_disappears(
    mock_managed_service, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    uploads = []
    ends = []

    def upload(job, data, **kwargs):
        assert job == job_id
        uploads.append(data.read())
        # Lose the remaining file after the first upload has been accepted.
        files[1].unlink()

    def end(job, outcome, **kwargs):
        ends.append((job, outcome, kwargs))

    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_collector_job", end)

    service._poll()
    service._poll()

    assert uploads == [b"file-0"]
    assert len(ends) == 1, (
        "Missing staged data must fail the job instead of retrying forever"
    )
    assert ends[0][:2] == (job_id, ManagedJobOutcome.FAILED)
    assert ends[0][2]["failure_message"]
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()


@pytest.mark.parametrize("next_request", ["next-file", "end", "retry-upload"])
def test_cloud_checks_heartbeat_before_sending_more_results_or_ending(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path, next_request
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "output"
    output.mkdir()
    files = [output / "first.json"]
    if next_request != "end":
        files.append(output / "second.json")
    for path in files:
        path.write_text(Graph(graph={}).model_dump_json())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    service.worker.future.set_result(result)

    state = mock_bloodhound_api.app.state
    state.collector_job_heartbeat_statuses = [404]
    sent = 2 if next_request == "retry-upload" else 1
    if next_request == "retry-upload":
        state.managed_ingest_statuses = [202, 503]
    original_upload = service.client.upload_collector_job_data

    def upload(job, data, **kwargs):
        try:
            original_upload(job, data, **kwargs)
        finally:
            if len(state.managed_ingest_requests) == sent:
                clock.now = 300

    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)
    service._poll()
    service._poll()

    assert state.managed_events == ["ingest"] * sent + ["heartbeat"]
    assert state.managed_ingest_requests == [job_id] * sent
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert result.uploaded_files == 1
    assert state.collector_job_end_requests == []
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None
    assert not output.exists()


@pytest.mark.parametrize("heartbeat_status", [200, 404], ids=["renewed", "lost"])
def test_completed_job_end_retry_checks_due_heartbeat_before_sending(
    mock_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    heartbeat_status,
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state
    state.collector_job_end_statuses = [503]
    state.collector_job_heartbeat_statuses = [heartbeat_status]
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_result(Result({}, job_id))
    assert service.jobs.next_heartbeat_at == 300
    clock.now = 299
    service._poll()  # The /end retry delay crosses the 300-second deadline.

    assert clock.now > 300
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    if heartbeat_status == 200:
        assert state.managed_events == ["end", "heartbeat", "end"]
    else:
        assert state.managed_events == ["end", "heartbeat"]
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


def test_launch_failure_end_retry_checks_due_heartbeat_before_sending(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state
    state.collector_job_end_statuses = [503]
    state.collector_job_heartbeat_statuses = [200]
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    def fail_submit(*args, **kwargs):
        assert service.jobs.next_heartbeat_at == 300
        clock.now = 299
        raise RuntimeError("raw-provider-secret")

    monkeypatch.setattr(service.worker.executor, "submit", fail_submit)
    with pytest.raises(RuntimeError, match="raw-provider-secret"):
        # Reporting the launch failure crosses the 300-second heartbeat deadline.
        service.jobs.run_claimed_job(job_id, {}, {})

    assert clock.now > 300
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert state.managed_events == ["end", "heartbeat", "end"]
    assert state.collector_job_end_requests[-1]["body"] == {
        "outcome": "failed",
        "failure_message": "Failed to start collector 'openhound-faker'",
    }
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None


@pytest.mark.parametrize("claim_lost", [False, True], ids=["renew", "lost"])
def test_cloud_heartbeats_while_ingest_is_in_flight(
    make_service, mock_bloodhound_api, monkeypatch, tmp_path, claim_lost
):
    service = make_service(managed=True, mock_delivery=False)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state

    def unexpected_retry(now):
        pytest.fail(
            "Expected the request to finish or be cancelled during the first drain"
        )

    clock = FakeClock(unexpected_retry)
    clock.install(monkeypatch)
    if claim_lost:
        state.collector_job_heartbeat_statuses = [404]
    output = tmp_path / "output"
    output.mkdir()
    files = [output / "first.json", output / "second.json"]
    graph = Graph(graph={}).model_dump_json()
    for path in files:
        path.write_text(graph)
    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_result(Result({}, job_id, output, files))

    started_requests = Queue()
    response_ready = Event()
    sent_requests = []

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            sent_requests.append((self.path, body, self.headers["Authorization"]))
            started_requests.put(None)
            if not response_ready.wait(timeout=15):
                return
            self.send_response(202)
            self.end_headers()

    original_wait = cloud_jobs.wait
    waiting_for_heartbeat = False

    def wait_for_request(handles, timeout):
        nonlocal waiting_for_heartbeat
        if waiting_for_heartbeat:
            assert state.collector_job_heartbeat_requests == [(job_id, b"")]
            response_ready.set()
            waiting_for_heartbeat = False
        else:
            started_requests.get(timeout=10)
            if not response_ready.is_set():
                assert timeout == 300
                clock.now += timeout
                waiting_for_heartbeat = True
                return []
        ready = original_wait(handles, timeout=10)
        assert ready
        return ready

    monkeypatch.setattr(cloud_jobs, "wait", wait_for_request)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        service.client.base_uri = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            service._shutdown()
            assert response_ready.is_set() is not claim_lost
        finally:
            response_ready.set()
            server.shutdown()
            thread.join()

    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()
    assert sent_requests == [
        (
            f"/api/v2/collie-job-queue/{job_id}/ingest",
            graph.encode(),
            "bhesignature test-id",
        )
    ] * (1 if claim_lost else 2)
    assert state.collector_job_end_requests == (
        [] if claim_lost else [{"job_id": job_id, "body": {"outcome": "succeeded"}}]
    )


@pytest.mark.parametrize(
    ("response_first", "claim_lost"),
    [(False, False), (False, True), (True, False), (True, True)],
    ids=[
        "heartbeat-first-renewed",
        "heartbeat-first-lost",
        "response-first-renewed",
        "response-first-lost",
    ],
)
def test_upload_401_deadline_is_checked_before_refresh(
    make_service, mock_bloodhound_api, monkeypatch, tmp_path, response_first, claim_lost
):
    service = make_service(managed=True, mock_delivery=False)
    monkeypatch.setattr(service.jobs, "check_cloud_collector_jobs", lambda: None)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state
    state.collector_job_heartbeat_statuses = [404 if claim_lost else 200]
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"graph-{index}".encode())
    result = Result({}, job_id, output, files)
    service.worker.future.set_result(result)
    started, release = Event(), Event()
    events, streams, processes = [], [], []
    original_wait = cloud_jobs.wait
    original_request = requests.request
    original_open = Path.open
    original_process = cloud_jobs.multiprocessing.get_context("spawn").Process

    def refresh():
        events.append("refresh")
        return BHECredentials(token_id="new-id", token_key="new-key")

    service.client._credential_refresh = refresh

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            first = not started.is_set()
            key = b"test-key" if first else b"new-key"
            # Verify the actual signed body, not just the Authorization label.
            digest = hmac.digest(key, f"POST{self.path}".encode(), "sha256")
            digest = hmac.digest(
                digest, self.headers["RequestDate"][:13].encode(), "sha256"
            )
            assert (
                self.headers["Signature"]
                == base64.b64encode(hmac.digest(digest, body, "sha256")).decode()
            )
            events.append("ingest")
            if first:
                started.set()
                assert release.wait(10)
            self.send_response(401 if first else 202)
            self.end_headers()

    def request(method, url, **kwargs):
        endpoint = urlsplit(url).path.rsplit("/", 1)[-1]
        events.append(endpoint)
        response = original_request(method, url, **kwargs)
        if endpoint == "heartbeat":
            release.set()
        return response

    def wait(handles, timeout):
        if "heartbeat" in events:
            ready = original_wait(handles, timeout=10)
            assert ready
            return ready
        assert started.wait(10)
        clock.now = 300
        if response_first:
            release.set()
            ready = original_wait(handles, timeout=10)
            assert ready
            return ready
        return []

    def open_file(path, *args, **kwargs):
        stream = original_open(path, *args, **kwargs)
        if path in files:
            streams.append(stream)
        return stream

    def process(*args, **kwargs):
        child = original_process(*args, **kwargs)
        processes.append(child)
        return child

    remove_output = scheduler_worker.shutil.rmtree

    def cleanup(path, *args, **kwargs):
        if path == output:
            assert streams and all(stream.closed for stream in streams)
            assert all(child._closed for child in processes)
        return remove_output(path, *args, **kwargs)

    monkeypatch.setattr(cloud_jobs, "wait", wait)
    monkeypatch.setattr(requests, "request", request)
    monkeypatch.setattr(Path, "open", open_file)
    monkeypatch.setattr(
        cloud_jobs.multiprocessing.get_context("spawn"), "Process", process
    )
    monkeypatch.setattr(scheduler_worker.shutil, "rmtree", cleanup)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        service.client.base_uri = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            service._poll()
        finally:
            release.set()
            server.shutdown()
            thread.join()
    expected = ["ingest", "heartbeat"]
    if not claim_lost:
        expected += ["refresh", "ingest", "ingest", "end"]
    assert events == expected
    assert result.uploaded_files == (0 if claim_lost else 2)
    assert service.worker.job_running is None
    assert not output.exists()


def test_blocked_upload_claim_loss_closes_socket_stream_and_process_before_cleanup(
    make_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    service = make_service(managed=True, mock_delivery=False)
    monkeypatch.setattr(service.jobs, "check_cloud_collector_jobs", lambda: None)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    state = mock_bloodhound_api.app.state
    state.collector_job_heartbeat_statuses = [404]
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"graph-{index}".encode())
    result = Result({}, job_id, output, files)
    service.worker.future.set_result(result)
    started, disconnected = Event(), Event()
    events, streams, processes = [], [], []
    original_wait = cloud_jobs.wait
    original_request = requests.request
    original_open = Path.open
    original_process = cloud_jobs.multiprocessing.get_context("spawn").Process

    def refresh():
        events.append("refresh")
        return BHECredentials(token_id="new-id", token_key="new-key")

    service.client._credential_refresh = refresh

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            digest = hmac.digest(b"test-key", f"POST{self.path}".encode(), "sha256")
            digest = hmac.digest(
                digest, self.headers["RequestDate"][:13].encode(), "sha256"
            )
            assert (
                self.headers["Signature"]
                == base64.b64encode(hmac.digest(digest, body, "sha256")).decode()
            )
            events.append("ingest")
            started.set()
            # Never respond: only cancellation may close this socket.
            self.connection.settimeout(10)
            if self.rfile.read(1) == b"":
                disconnected.set()

    def request(method, url, **kwargs):
        endpoint = urlsplit(url).path.rsplit("/", 1)[-1]
        events.append(endpoint)
        return original_request(method, url, **kwargs)

    def wait(handles, timeout):
        if "heartbeat" in events:
            ready = original_wait(handles, timeout=10)
            assert ready
            return ready
        assert started.wait(10)
        clock.now = 300
        return []

    def open_file(path, *args, **kwargs):
        stream = original_open(path, *args, **kwargs)
        if path in files:
            streams.append(stream)
        return stream

    def process(*args, **kwargs):
        child = original_process(*args, **kwargs)
        processes.append(child)
        return child

    remove_output = scheduler_worker.shutil.rmtree

    def cleanup(path, *args, **kwargs):
        if path == output:
            assert streams and all(stream.closed for stream in streams)
            assert all(child._closed for child in processes)
            assert disconnected.wait(5), "blocked socket was not closed by cancellation"
        return remove_output(path, *args, **kwargs)

    monkeypatch.setattr(cloud_jobs, "wait", wait)
    monkeypatch.setattr(requests, "request", request)
    monkeypatch.setattr(Path, "open", open_file)
    monkeypatch.setattr(
        cloud_jobs.multiprocessing.get_context("spawn"), "Process", process
    )
    monkeypatch.setattr(scheduler_worker.shutil, "rmtree", cleanup)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        service.client.base_uri = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            service._poll()
        finally:
            server.shutdown()
            thread.join()
    assert events == ["ingest", "heartbeat"]
    assert result.uploaded_files == 0
    assert service.worker.job_running is None
    assert not output.exists()


@pytest.mark.parametrize(
    "upload_error",
    [
        BloodHoundHTTPError("temporary error", 500),
        BloodHoundHTTPError("rate limited", 429),
        requests.ConnectionError("connection interrupted"),
        requests.Timeout("upload timed out"),
    ],
    ids=["http-500", "http-429", "connection-error", "timeout"],
)
def test_cloud_completion_retries_remaining_uploads_before_ending(
    mock_managed_service, monkeypatch, tmp_path, upload_error
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / "nodes.json", output / "edges.json"]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    status = SchedulerStatus()
    status.start()
    status.reserve(job_id, "awaiting_upload")
    service.jobs.status = status
    calls = []

    def upload(job, data, **kwargs):
        assert job == job_id
        calls.append(data.read())
        if len(calls) == 2:
            raise upload_error

    def end(job, outcome, **kwargs):
        calls.append((job, outcome))

    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_collector_job", end)

    with pytest.raises(type(upload_error)):
        service.jobs._handle_completed_job(job_id)
    assert result.uploaded_files == 1
    assert service.worker.future is future
    assert service.worker.job_running == job_id
    assert output.exists()
    assert status.snapshot()["jobs"][job_id]["state"] == "uploading"

    service.jobs._handle_completed_job(job_id)
    assert calls == [
        b"file-0",
        b"file-1",
        b"file-1",
        (str(job_id), ManagedJobOutcome.SUCCEEDED),
    ]
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()
    assert status.snapshot()["available_slots"] == 1


@pytest.mark.parametrize("status", [400, 401, 403, 415])
@pytest.mark.parametrize(
    "retry_end", [False, True], ids=["end-accepted", "end-retried"]
)
def test_permanent_upload_rejection_ends_failed_without_retrying_upload(
    mock_managed_service, monkeypatch, tmp_path, caplog, status, retry_end
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    files = [output / f"part-{index}.json" for index in range(3)]
    for index, path in enumerate(files):
        path.write_bytes(f"file-{index}".encode())
    result = Result(results={}, job_id=job_id, output_path=output, data_files=files)
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    uploads = []
    ends = []

    def upload(job, data, **kwargs):
        uploads.append((job, data.read()))
        if len(uploads) == 2:
            raise BloodHoundHTTPError("sensitive-response-body", status)

    def end(job, outcome, *, failure_message, **kwargs):
        ends.append((job, outcome, failure_message))
        if retry_end and len(ends) == 1:
            raise BloodHoundHTTPError("temporary error", 500)

    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_collector_job", end)

    if retry_end:
        with pytest.raises(BloodHoundHTTPError):
            service.jobs._handle_completed_job(job_id)
        assert service.worker.future is future
        assert service.worker.job_running == job_id
        assert output.exists()

    service.jobs._handle_completed_job(job_id)

    assert uploads == [(job_id, b"file-0"), (job_id, b"file-1")]
    assert ends == [
        (
            job_id,
            ManagedJobOutcome.FAILED,
            f"Collector data upload rejected (HTTP {status})",
        )
    ] * (2 if retry_end else 1)
    assert "sensitive-response-body" not in caplog.text
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()


@pytest.mark.parametrize("status", [404, 409])
def test_upload_for_missing_or_stopped_job_aborts_without_reporting_outcome(
    mock_managed_service, monkeypatch, tmp_path, caplog, status
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    data_file = output / "graph.json"
    data_file.write_bytes(b"graph")
    future = Future()
    future.set_result(
        Result(results={}, job_id=job_id, output_path=output, data_files=[data_file])
    )
    service.worker.job_running = job_id
    service.worker.future = future
    service.jobs.next_heartbeat_at = 30
    scheduler_status = SchedulerStatus()
    scheduler_status.start()
    scheduler_status.reserve(job_id, "awaiting_upload")
    service.jobs.status = scheduler_status

    def upload(job, data, **kwargs):
        raise BloodHoundHTTPError("sensitive-response-body", status)

    def unexpected_end(*args, **kwargs):
        raise AssertionError("A missing or stopped job must not receive an outcome")

    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_collector_job", unexpected_end)
    service.jobs._handle_completed_job(job_id)

    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None
    assert scheduler_status.snapshot()["jobs"] == {}
    assert scheduler_status.snapshot()["available_slots"] == 1
    assert not output.exists()
    assert "sensitive-response-body" not in caplog.text


def test_cloud_end_retry_does_not_upload_accepted_files_again(
    mock_managed_service, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    data_file = output / "nodes.json"
    data_file.write_bytes(b"graph")
    result = Result(
        results={}, job_id=job_id, output_path=output, data_files=[data_file]
    )
    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    status = SchedulerStatus()
    status.start()
    status.reserve(job_id, "awaiting_upload")
    service.jobs.status = status
    uploads = []
    ends = []
    monkeypatch.setattr(
        service.client,
        "upload_collector_job_data",
        lambda job, data, **kwargs: uploads.append(data.read()),
    )

    snapshots = []

    def end(job, outcome, **kwargs):
        snapshots.append(status.snapshot())
        ends.append((job, outcome))
        if len(ends) == 1:
            raise BloodHoundHTTPError("temporary error", 500)

    monkeypatch.setattr(service.client, "end_collector_job", end)
    with pytest.raises(BloodHoundHTTPError):
        service.jobs._handle_completed_job(job_id)
    assert output.exists()
    assert service.worker.future is future
    service.jobs._handle_completed_job(job_id)
    assert uploads == [b"graph"]
    assert ends == [(str(job_id), ManagedJobOutcome.SUCCEEDED)] * 2
    assert snapshots[0] == snapshots[1]
    assert snapshots[0]["jobs"][job_id]["state"] == "finalizing"
    assert status.snapshot()["available_slots"] == 1
    assert not output.exists()


def test_cloud_collection_failure_ends_failed_without_upload(
    mock_managed_service, monkeypatch
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    future = Future()
    future.set_exception(ExtensionNotFoundError("missing collector"))
    service.worker.job_running = job_id
    service.worker.future = future
    ends = []
    monkeypatch.setattr(
        service.client,
        "end_collector_job",
        lambda *args, **kwargs: ends.append((args, kwargs)),
    )

    def unexpected_upload(*args, **kwargs):
        raise AssertionError("Failed collections must not upload")

    monkeypatch.setattr(service.client, "upload_collector_job_data", unexpected_upload)
    service.jobs._handle_completed_job(job_id)
    assert ends[0][0] == (str(job_id), ManagedJobOutcome.FAILED)
    assert ends[0][1]["failure_message"] == "Collector 'openhound-faker' not found"
    assert service.worker.future is service.worker.job_running is None


@pytest.mark.parametrize("saved_runs", [False, True], ids=["ephemeral", "saved-run"])
def test_cloud_collection_stages_then_uploads_before_job_end(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path, saved_runs
):
    service = mock_managed_service
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / ".dlt"))
    if saved_runs:
        monkeypatch.setenv("OPENHOUND__RUNS_DIRECTORY", str(tmp_path / "runs"))
    monkeypatch.setattr(
        scheduler_worker.dataflow,
        "Path",
        lambda value: tmp_path if value == "/tmp/openhound" else Path(value),
    )
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    result = _subprocess_collect("faker", job_id, cloud_collection=True)
    assert result.data_files
    assert mock_bloodhound_api.app.state.managed_ingest_requests == []
    assert mock_bloodhound_api.app.state.ingested_nodes == 0
    assert mock_bloodhound_api.app.state.ingested_edges == 0

    future = Future()
    future.set_result(result)
    service.worker.job_running = job_id
    service.worker.future = future
    service.jobs._handle_completed_job(job_id)

    state = mock_bloodhound_api.app.state
    assert state.managed_ingest_requests == [str(job_id)] * len(result.data_files)
    assert state.managed_ingested_nodes == 1000
    assert state.managed_ingested_edges == 10000
    assert state.collector_job_end_requests == [
        {"job_id": str(job_id), "body": {"outcome": "succeeded"}}
    ]
    assert state.job_ended is False
    assert not result.output_path.exists()
    if saved_runs:
        workspace = result.output_path.parent
        assert (workspace / "run.json").is_file()
        assert (workspace / "raw" / "faker").is_dir()
        assert (workspace / "pipelines" / "faker_convert" / "state.json").is_file()


def test_failed_cloud_conversion_cleans_up_staged_files(monkeypatch, tmp_path):
    output = tmp_path / "openhound-job-test"

    def staging_directory(*, prefix):
        assert prefix == "openhound-job-"
        output.mkdir()
        return str(output)

    monkeypatch.setattr(scheduler_worker.tempfile, "mkdtemp", staging_directory)
    collector = SimpleNamespace(name="example", package_version="1", metadata=None)
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )

    def fail(extension, output_path):
        (output_path / "partial.json").write_text("partial")
        raise RuntimeError("conversion failed")

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", fail)

    with pytest.raises(CloudConfigurationError, match="check worker logs"):
        _subprocess_collect(
            "example",
            "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d",
            cloud_collection=True,
        )
    assert not output.exists()


def test_cloud_completion_streams_graph_to_api_before_ending(
    mock_managed_service, mock_bloodhound_api, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    output = tmp_path / "output"
    output.mkdir()
    data_file = output / "graph.json"
    payload = json.loads((DATA_ROOT / "sample_graph.json").read_text())
    for node in payload["graph"]["nodes"]:
        node["properties"]["environmentid"] = "test-environment"
    content = json.dumps(payload).encode()
    data_file.write_bytes(content)
    graph = Graph.model_validate_json(content)
    future = Future()
    future.set_result(
        Result(results={}, job_id=job_id, output_path=output, data_files=[data_file])
    )
    service.worker.job_running = job_id
    service.worker.future = future

    service.jobs._handle_completed_job(job_id)

    state = mock_bloodhound_api.app.state
    assert state.managed_ingest_requests == [str(job_id)]
    assert state.managed_ingested_nodes == len(graph.graph.nodes)
    assert state.managed_ingested_edges == len(graph.graph.edges)
    assert state.collector_job_end_requests == [
        {"job_id": str(job_id), "body": {"outcome": "succeeded"}}
    ]
    assert state.ingested_nodes == 0
    assert state.ingested_edges == 0
    assert state.job_ended is False
    assert not output.exists()

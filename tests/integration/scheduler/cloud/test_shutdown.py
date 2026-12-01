import os
import signal
from concurrent.futures import Future
from concurrent.futures.process import BrokenProcessPool
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from types import SimpleNamespace

import pytest
import requests

from openhound.core.clients import bloodhound_enterprise
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.clients.bloodhound_enterprise import ManagedJobOutcome
from openhound.scheduler import cloud_jobs
from openhound.scheduler import service as scheduler_service
from openhound.scheduler.cloud_jobs import CloudJobProcessingError
from openhound.scheduler.status import SchedulerStatus
from openhound.scheduler.worker import Result

from ..helpers import FakeClock


@pytest.mark.parametrize("pending", ["claim", "start", "failure"])
def test_cloud_scheduler_reconciles_reserved_job_while_draining(
    stateful_managed_service, mock_bloodhound_api, monkeypatch, pending
):
    service = stateful_managed_service
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job_id = state.collector_job_claim_response["id"]
    service.status = service.jobs.status = SchedulerStatus()
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    completed = Future()
    completed.set_result(Result({}, job_id))
    monkeypatch.setattr(
        service.worker.executor, "submit", lambda *args, **kwargs: completed
    )

    method = {
        "claim": "claim_collector_job",
        "start": "start_collector_job",
        "failure": "end_collector_job",
    }[pending]
    if pending == "failure":
        state.collector_job_claim_response["secret_key_id"] = None
    original = getattr(service.client, method)
    attempts = []

    def flaky_request(*args, **kwargs):
        attempts.append(service.status.snapshot()["state"])
        if pending == "start":
            # Simulate BHE accepting start before the client loses the response.
            original(*args, **kwargs)
        if len(attempts) <= 2:
            raise requests.Timeout("Temporary response loss")
        if pending != "start":
            return original(*args, **kwargs)

    def begin_shutdown(seconds):
        assert seconds == service.interval
        service._exit_handler(scheduler_service.signal.SIGTERM, None)
        return True

    def wait_for_retry(seconds):
        assert seconds == service.interval
        assert attempts == ["busy", "draining"]
        assert service.status.snapshot()["occupied_slots"] == 1

    monkeypatch.setattr(service.client, method, flaky_request)
    monkeypatch.setattr(service.status, "wait_for_shutdown", begin_shutdown)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    monkeypatch.setattr(scheduler_service.time, "sleep", wait_for_retry)

    service.start()

    assert attempts == ["busy", "draining", "draining"]
    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_end_requests[0]["body"]["outcome"] == (
        "failed" if pending == "failure" else "succeeded"
    )
    assert len(state.collector_job_end_requests) == 1
    assert service.worker.future is None
    assert service.jobs._pending_cloud_claim is None
    assert service.jobs._pending_cloud_start is None
    assert service.jobs._pending_cloud_failure is None
    assert service.status.snapshot()["jobs"] == {}
    assert service.status.snapshot()["state"] == "draining"


@pytest.mark.parametrize(
    "pending,request_duration",
    [("claim", 0), ("start", 0), ("failure", 0), ("failure", 61)],
    ids=[
        "claim-retries",
        "start-retries",
        "failure-retries",
        "failure-overruns-deadline",
    ],
)
def test_cloud_scheduler_stops_reconciliation_at_drain_deadline(
    stateful_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    caplog,
    pending,
    request_duration,
):
    service = stateful_managed_service
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job_id = state.collector_job_claim_response["id"]
    service.status = service.jobs.status = SchedulerStatus()
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    service.interval = 25

    method = {
        "claim": "claim_collector_job",
        "start": "start_collector_job",
        "failure": "end_collector_job",
    }[pending]
    if pending == "failure":
        state.collector_job_claim_response["secret_key_id"] = None
    original = getattr(service.client, method)
    now = 0
    attempts = []
    waits = []
    shutdowns = []

    def lose_response(request_job_id, *args, **kwargs):
        nonlocal now
        assert request_job_id == job_id
        if pending != "failure":
            original(request_job_id, *args, **kwargs)
        if service.status.draining:
            attempts.append(now)
            now += request_duration
        raise requests.Timeout("Temporary response loss")

    def wait(seconds):
        nonlocal now
        waits.append(seconds)
        now += seconds
        # Bound the test even against the original retry loop.
        assert now <= 60

    monkeypatch.setattr(service.client, method, lose_response)
    with pytest.raises(CloudJobProcessingError):
        service.jobs._poll_cloud_jobs()
    assert service.status.snapshot()["occupied_slots"] == 1
    service.status.draining = True
    clock = SimpleNamespace(monotonic=lambda: now, sleep=wait)
    monkeypatch.setattr(scheduler_service, "time", clock)
    monkeypatch.setattr(cloud_jobs, "time", clock)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    monkeypatch.setattr(service.worker, "close", lambda: shutdowns.append(now))

    service.start()

    assert attempts == ([0] if request_duration else [0, 25, 50])
    assert waits == ([] if request_duration else [25, 25, 10])
    assert shutdowns == [max(request_duration, 60)]
    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_end_requests == []
    assert state.collector_job_active_id == job_id
    assert service.worker.executor.submitted == []
    assert service.jobs._pending_cloud_claim is None
    assert service.jobs._pending_cloud_start is None
    assert service.jobs._pending_cloud_failure is None
    assert service.status.snapshot()["jobs"] == {}
    warnings = [
        record for record in caplog.records if "shutdown deadline" in record.message
    ]
    assert len(warnings) == 1
    assert warnings[0].job_id == job_id
    assert "BHE state is unconfirmed" in warnings[0].message


def test_cloud_scheduler_does_not_claim_discovered_job_after_shutdown(
    managed_service, mock_bloodhound_api, monkeypatch
):
    service = managed_service
    service.status = service.jobs.status = SchedulerStatus()
    discover = service.jobs.check_cloud_collector_jobs

    def discover_while_stopping():
        job = discover()
        service._exit_handler(scheduler_service.signal.SIGTERM, None)
        return job

    monkeypatch.setattr(
        service.jobs, "check_cloud_collector_jobs", discover_while_stopping
    )
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)

    service.start()

    state = mock_bloodhound_api.app.state
    assert len(state.collector_job_queue_requests) == 1
    assert state.collector_job_claim_requests == []
    assert service.status.snapshot()["jobs"] == {}


def test_shutdown_retries_unconfirmed_worker_failure(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    job_id = "collector-job-123"
    state = mock_bloodhound_api.app.state
    max_attempts = bloodhound_enterprise.MANAGED_JOB_END_MAX_ATTEMPTS
    state.collector_job_end_statuses = [500] * max_attempts
    clock = FakeClock()
    clock.install(monkeypatch)
    monkeypatch.setattr(bloodhound_enterprise, "time", clock)

    service.jobs.run_claimed_job(job_id, {}, {})
    service.worker.future.set_exception(BrokenProcessPool("worker crashed"))
    service._poll()

    assert state.managed_events == ["end"] * max_attempts
    assert state.collector_job_queue_requests == []
    assert service.worker.done
    assert service.worker.job_running == job_id

    assert service.jobs.next_heartbeat_at == 300
    clock.now = 1200
    service._shutdown()

    assert state.managed_events == ["end"] * max_attempts + ["heartbeat", "end"]
    assert state.collector_job_end_requests == [state.collector_job_end_requests[0]] * (
        max_attempts + 1
    )
    assert service.jobs.next_heartbeat_at is None


def test_shutdown_keeps_heartbeating_until_cloud_worker_finishes(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    future = Future()

    def finish_worker(now):
        if now >= 630 and not future.done():
            future.set_result(Result(results={}, job_id="collector-job-123"))

    clock = FakeClock(finish_worker)
    monkeypatch.setattr(
        service.worker.executor, "submit", lambda *args, **kwargs: future
    )
    clock.install(monkeypatch)

    service.jobs.run_claimed_job("collector-job-123", {}, {})
    service._shutdown()

    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == [
        ("collector-job-123", b""),
        ("collector-job-123", b""),
    ]
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": "collector-job-123", "body": {"outcome": "succeeded"}}
    ]
    assert service.worker.future is None


@pytest.fixture
def staged_completion(mock_managed_service, tmp_path):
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
    service.interval = 300
    service.jobs.next_heartbeat_at = 300
    return result, future


def test_cloud_shutdown_retries_unacknowledged_staged_upload(
    mock_managed_service, mock_bloodhound_api, staged_completion, monkeypatch, caplog
):
    service = mock_managed_service
    result, future = staged_completion
    job_id = result.job_id
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    uploads = []

    def upload(job, data, **kwargs):
        assert job == job_id
        uploads.append((clock.now, data.read()))
        if len(uploads) == 2:
            raise requests.Timeout("sensitive-response-body")

    def check_retry_state(now):
        assert now == 300, "Expected a single wait before retrying the upload"
        assert service.worker.future is future
        assert service.worker.job_running == job_id
        assert result.uploaded_files == 1, "The first upload was already acknowledged"
        assert result.output_path.exists()
        assert state.collector_job_end_requests == [], (
            "Cannot report before upload completes"
        )

    clock.on_sleep = check_retry_state
    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)

    service._shutdown()

    assert uploads == [(0, b"file-0"), (0, b"file-1"), (300, b"file-1")]
    assert state.managed_events == ["heartbeat", "end"]
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "succeeded"}}
    ]
    assert state.job_ended is False
    assert service.worker.future is service.worker.job_running is None
    assert not result.output_path.exists()
    assert "sensitive-response-body" not in caplog.text


@pytest.mark.parametrize(
    "outcome",
    [ManagedJobOutcome.SUCCEEDED, ManagedJobOutcome.FAILED],
    ids=["succeeded", "failed"],
)
def test_cloud_shutdown_retries_final_outcome_report_without_reuploading(
    mock_managed_service,
    mock_bloodhound_api,
    staged_completion,
    monkeypatch,
    caplog,
    outcome,
):
    service = mock_managed_service
    result, future = staged_completion
    job_id = result.job_id
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    uploads = []
    reports = []
    original_end = service.client.end_collector_job

    def upload(job, data, **kwargs):
        assert job == job_id
        uploads.append(data.read())
        if len(uploads) == 2 and outcome == ManagedJobOutcome.FAILED:
            raise BloodHoundHTTPError("sensitive-response-body", 415)

    def end(job, reported_outcome, *, failure_message, **kwargs):
        reports.append((clock.now, job, reported_outcome, failure_message))
        if len(reports) == 1:
            raise BloodHoundHTTPError("sensitive-response-body", 500)
        return original_end(
            job, reported_outcome, failure_message=failure_message, **kwargs
        )

    def check_retry_state(now):
        assert now == 300, "Expected a single wait before retrying the report"
        assert len(reports) == 1, "The initial report attempt must precede the retry"
        assert service.worker.future is future
        assert service.worker.job_running == job_id
        assert result.uploaded_files == (
            2 if outcome == ManagedJobOutcome.SUCCEEDED else 1
        )
        assert result.output_path.exists()
        assert state.collector_job_end_requests == []

    clock.on_sleep = check_retry_state
    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)
    monkeypatch.setattr(service.client, "end_collector_job", end)

    service._shutdown()

    body = {"outcome": outcome.value}
    failure_message = None
    if outcome == ManagedJobOutcome.FAILED:
        failure_message = body["failure_message"] = (
            "Collector data upload rejected (HTTP 415)"
        )
    assert reports == [
        (0, job_id, outcome, failure_message),
        (300, job_id, outcome, failure_message),
    ]
    assert uploads == [b"file-0", b"file-1"]
    assert state.managed_events == ["heartbeat", "end"]
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert state.collector_job_end_requests == [{"job_id": job_id, "body": body}]
    assert state.job_ended is False
    assert service.worker.future is service.worker.job_running is None
    assert not result.output_path.exists()
    assert "sensitive-response-body" not in caplog.text


@pytest.mark.skipif(not hasattr(signal, "pthread_sigmask"), reason="POSIX signals")
@pytest.mark.parametrize(
    "during_startup", [False, True], ids=["in-flight", "during-spawn"]
)
def test_sigint_preserves_upload_and_scheduler_owned_drain(
    make_service, monkeypatch, tmp_path, during_startup
):
    import multiprocessing.util

    service = make_service(managed=True, mock_delivery=False)
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    service.jobs.run_claimed_job(job_id, {}, {})
    output = tmp_path / "staged"
    output.mkdir()
    files = [output / f"{index}.json" for index in range(2)]
    for index, path in enumerate(files):
        path.write_bytes(f"graph-{index}".encode())
    result = Result({}, job_id, output, files)
    service.worker.future.set_result(result)
    children, bodies = [], []
    started, release = Event(), Event()
    spawn = multiprocessing.util.spawnv_passfds
    original_wait = cloud_jobs.wait

    class DeliveryAPI(BaseHTTPRequestHandler):
        def do_POST(self):
            bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
            if len(bodies) == 1 and not during_startup:
                started.set()
                assert release.wait(10)
            self.send_response(202)
            self.end_headers()

    def spawn_child(executable, args, fds):
        pid = spawn(executable, args, fds)
        if any(b"spawn_main" in os.fsencode(arg) for arg in args):
            children.append(pid)
            if during_startup and len(children) == 1:
                assert signal.SIGINT in signal.pthread_sigmask(signal.SIG_BLOCK, set())
                # The child has not received its target over the spawn pipe yet.
                os.kill(pid, signal.SIGINT)
                signal.raise_signal(signal.SIGINT)
        return pid

    def wait(handles, timeout):
        if not during_startup and not service.exit:
            assert started.wait(10), "First upload never reached the HTTP server"
            os.kill(children[0], signal.SIGINT)
            signal.raise_signal(signal.SIGINT)
            assert not original_wait(handles, timeout=0.1), (
                "SIGINT must not terminate the in-flight upload"
            )
            release.set()
        ready = original_wait(handles, timeout=10)
        assert ready, "Upload did not finish during shutdown"
        return ready

    previous_handler = signal.signal(signal.SIGINT, service._exit_handler)
    monkeypatch.setattr(multiprocessing.util, "spawnv_passfds", spawn_child)
    monkeypatch.setattr(cloud_jobs, "wait", wait)
    with ThreadingHTTPServer(("127.0.0.1", 0), DeliveryAPI) as server:
        service.client.base_uri = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            service._poll()
            service._shutdown()
        finally:
            signal.signal(signal.SIGINT, previous_handler)
            release.set()
            server.shutdown()
            thread.join()
    assert service.exit
    assert bodies == [b"graph-0", b"graph-1"]
    assert len(children) == 2  # No retry process, and /end is synchronous.
    assert result.uploaded_files == 2


def test_cloud_shutdown_retries_upload_across_multiple_heartbeat_intervals(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path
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
    service.interval = 30
    service.jobs.next_heartbeat_at = 300
    clock = FakeClock()
    clock.install(monkeypatch)
    uploads = []
    heartbeats = []
    retry_times = []
    original_heartbeat = service.client.heartbeat_collector_job

    def upload(job, data, **kwargs):
        assert job == job_id
        content = data.read()
        uploads.append((clock.now, content))
        if content == b"file-1" and clock.now < 930:
            raise BloodHoundHTTPError("temporary outage", 503)

    def heartbeat(job, **kwargs):
        heartbeats.append(clock.now)
        return original_heartbeat(job, **kwargs)

    def check_retry_state(now):
        assert now <= 930, "Shutdown should finish once the outage ends"
        retry_times.append(now)
        assert service.worker.future is future
        assert service.worker.job_running == job_id
        assert result.uploaded_files == 1
        assert output.exists()
        assert mock_bloodhound_api.app.state.collector_job_end_requests == []

    clock.on_sleep = check_retry_state
    monkeypatch.setattr(service.client, "upload_collector_job_data", upload)
    monkeypatch.setattr(service.client, "heartbeat_collector_job", heartbeat)

    service._shutdown()

    assert retry_times == list(range(30, 931, 30))
    assert uploads == [(0, b"file-0")] + [(now, b"file-1") for now in range(0, 931, 30)]
    assert heartbeats == [300, 600, 900]
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "succeeded"}}
    ]
    assert result.uploaded_files == 2
    assert service.worker.future is service.worker.job_running is None
    assert not output.exists()


def test_cloud_shutdown_cleans_staged_output_when_heartbeat_loses_claim(
    mock_managed_service, mock_bloodhound_api, monkeypatch, tmp_path
):
    service = mock_managed_service
    job_id = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"
    data_file = tmp_path / "output" / "graph.json"
    data_file.parent.mkdir()
    data_file.write_bytes(b"graph")
    future = Future()
    future.set_result(
        Result(
            results={},
            job_id=job_id,
            output_path=data_file.parent,
            data_files=[data_file],
        )
    )
    service.worker.job_running = job_id
    service.worker.future = future
    service.jobs.next_heartbeat_at = 0
    FakeClock().install(monkeypatch)

    def unexpected_upload(*args, **kwargs):
        raise AssertionError("A lost claim must not upload data")

    mock_bloodhound_api.app.state.collector_job_heartbeat_statuses = [404]
    monkeypatch.setattr(service.client, "upload_collector_job_data", unexpected_upload)
    service._shutdown()

    assert service.worker.future is service.worker.job_running is None
    assert not data_file.parent.exists()
    assert mock_bloodhound_api.app.state.collector_job_end_requests == []

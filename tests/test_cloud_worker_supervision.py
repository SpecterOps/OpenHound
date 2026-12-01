"""Real Cloud worker regressions; run as Linux PID 1 to check adopted children."""

import atexit
import faulthandler
import os
import signal
import struct
import sys
import time
from multiprocessing.connection import Connection
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import psutil
import pytest
from dlt.common.runners.pool_runner import PoolRunnerConfiguration, create_pool

from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.scheduler import cloud_jobs, service, worker

JOB_ID = "6bc0857e-9d9b-48c6-bbd8-77a31c5d351d"


def _child(ready):
    pending = ready.with_suffix(".tmp")
    pending.write_text(str(os.getpid()))
    pending.replace(ready)
    time.sleep(120)


def _normal_exit(root):
    if os.environ.get("CLOUD_WORKER_TEST_EXIT_HOLD") == "1":
        (root / "exiting").touch()
        _wait_until(lambda: (root / "release-exit").exists())
    (root / "normal-exit").write_text("exited")


def _secret():
    root = Path(os.environ["CLOUD_WORKER_TEST_ROOT"])
    (root / "refresh-started").touch()
    if os.environ.get("CLOUD_WORKER_TEST_REFRESH_HOLD") == "1":
        time.sleep(120)
    return BHECredentials("refreshed-key", "refreshed-id")


def _collection(collector, job_id, *args, **kwargs):
    root = Path(os.environ["CLOUD_WORKER_TEST_ROOT"])
    atexit.register(_normal_exit, root)
    extension = SimpleNamespace(name=collector, package_version="test", metadata=None)
    worker.CollectorManager.from_entrypoint = lambda: SimpleNamespace(
        collectors=[extension]
    )

    def pipeline(output_path=None, **options):
        if output_path is not None:
            output_path.mkdir(exist_ok=True)
            (output_path / "graph.json").write_bytes(b"graph")
        if os.environ.get("CLOUD_WORKER_TEST_CHILDREN") == "1":
            config = PoolRunnerConfiguration(
                pool_type="process",
                workers=4,
                start_method=os.environ["CLOUD_WORKER_TEST_METHOD"],
            )
            with create_pool(config) as pool:
                tasks = [
                    pool.submit(_child, root / f"child-{index}.pid")
                    for index in range(4)
                ]
                tasks[0].result()
        return {}

    worker.dataflow.pipeline = pipeline
    result = worker._subprocess_collect(collector, job_id, *args, **kwargs)
    if os.environ.get("CLOUD_WORKER_TEST_PARTIAL") == "1":
        send_bytes = Connection._send_bytes

        def partial_send(connection, payload):
            if len(payload) > 100000:
                # Leave the result reader blocked halfway through a framed message.
                os.write(connection.fileno(), struct.pack("!i", len(payload)))
                os.write(connection.fileno(), payload[:32])
                (root / "partial-result").touch()
                time.sleep(120)
            else:
                send_bytes(connection, payload)

        Connection._send_bytes = partial_send
        result.results["large"] = "x" * 1000000
    return result


def _wait_until(predicate):
    deadline = time.monotonic() + 15
    while not predicate():
        assert time.monotonic() < deadline, "worker did not reach test boundary"
        time.sleep(0.01)


class Clock:
    now = 0

    def monotonic(self):
        return self.now


@pytest.fixture
def scheduler(monkeypatch, tmp_path):
    client = Mock()
    monkeypatch.setattr(service, "BloodHoundEnterprise", lambda **kwargs: client)
    monkeypatch.setenv("CLOUD_WORKER_TEST_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENHOUND__RUNS_DIRECTORY", "")
    monkeypatch.delenv("OPENHOUND_DEFAULT_RUNS_DIRECTORY", raising=False)
    scheduler = service.Service(
        "http://unused", "key", "id", "fixture", cloud_collection=True
    )
    executor = scheduler.worker.executor
    submit = executor.submit
    monkeypatch.setattr(
        executor,
        "submit",
        lambda _, *args, **kwargs: submit(_collection, *args, **kwargs),
    )
    monkeypatch.setattr(scheduler.jobs, "check_cloud_collector_jobs", lambda: None)
    yield scheduler, client
    scheduler.worker.close()


@pytest.mark.parametrize("saved", [False, True])
def test_success_preserves_normal_exit_and_storage(
    scheduler, monkeypatch, tmp_path, saved
):
    scheduler, client = scheduler
    if saved:
        monkeypatch.setenv("OPENHOUND__RUNS_DIRECTORY", str(tmp_path / "runs"))
    scheduler.jobs.run_claimed_job(JOB_ID, {"sources": {}}, {})
    result = scheduler.worker.future.result(timeout=15)
    output = result.output_path
    _wait_until(lambda: scheduler.worker.done)
    scheduler._poll()

    assert (tmp_path / "normal-exit").read_text() == "exited"
    assert scheduler.worker.job_running is None
    assert not output.exists()
    assert (output.parent / "run.json").exists() is saved
    client.end_cloud_collector_job.assert_called_once()


def test_exit_hooks_finish_before_delivery_without_being_killed(
    scheduler, monkeypatch, tmp_path
):
    scheduler, client = scheduler
    monkeypatch.setenv("CLOUD_WORKER_TEST_EXIT_HOLD", "1")
    scheduler.jobs.run_claimed_job(JOB_ID, {"sources": {}}, {})
    result = scheduler.worker.future.result(timeout=15)
    _wait_until(lambda: (tmp_path / "exiting").exists())
    clock = Clock()
    clock.now = 300
    monkeypatch.setattr(cloud_jobs, "time", clock)
    scheduler.jobs.next_heartbeat_at = 300
    try:
        scheduler._poll()
        client.heartbeat_cloud_collector_job.assert_called_once()
        client.end_cloud_collector_job.assert_not_called()
        assert result.output_path.exists()
    finally:
        (tmp_path / "release-exit").touch()
    _wait_until(lambda: scheduler.worker.done)
    scheduler._poll()
    assert (tmp_path / "normal-exit").read_text() == "exited"
    client.end_cloud_collector_job.assert_called_once()
    assert not result.output_path.exists()


@pytest.mark.parametrize("outcome", ["success", "timeout", "claim-lost"])
def test_credential_refresh_is_bounded_and_cancellable(
    scheduler, monkeypatch, tmp_path, outcome
):
    scheduler, client = scheduler
    if outcome != "success":
        monkeypatch.setenv("CLOUD_WORKER_TEST_REFRESH_HOLD", "1")
    original_wait = cloud_jobs.wait
    children = []
    context = cloud_jobs.multiprocessing.get_context("spawn")
    original_process = context.Process

    def process(*args, **kwargs):
        child = original_process(*args, **kwargs)
        children.append(child)
        return child

    def wait(handles, timeout):
        _wait_until(lambda: (tmp_path / "refresh-started").exists())
        if outcome == "claim-lost":
            scheduler.jobs.next_heartbeat_at = 0
            return []
        return original_wait(handles, timeout)

    monkeypatch.setattr(context, "Process", process)
    monkeypatch.setattr(cloud_jobs, "wait", wait)
    if outcome == "claim-lost":
        client.heartbeat_cloud_collector_job.side_effect = BloodHoundHTTPError("lost", 404)
    if outcome == "timeout":
        monkeypatch.setattr(cloud_jobs, "_CREDENTIAL_REFRESH_TIMEOUT", 2)
    if outcome == "success":
        credentials = scheduler.jobs._run_credential_refresh(JOB_ID, _secret)
        assert credentials == BHECredentials("refreshed-key", "refreshed-id")
    else:
        error = (
            cloud_jobs._CloudClaimLost
            if outcome == "claim-lost"
            else cloud_jobs.requests.Timeout
        )
        with pytest.raises(error):
            scheduler.jobs._run_credential_refresh(JOB_ID, _secret)
    assert all(child._closed for child in children)
    assert not scheduler.jobs._refreshing_credentials


def test_standard_collection_keeps_normal_worker_exit(monkeypatch, tmp_path):
    client = Mock()
    client.management_available.data = []
    client.jobs_available = SimpleNamespace(data=[])
    monkeypatch.setattr(service, "BloodHoundEnterprise", lambda **kwargs: client)
    monkeypatch.setenv("CLOUD_WORKER_TEST_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENHOUND__RUNS_DIRECTORY", "")
    scheduler = service.Service(
        "http://unused", "key", "id", "fixture", cloud_collection=False
    )
    executor = scheduler.worker.executor
    submit = executor.submit
    monkeypatch.setattr(
        executor,
        "submit",
        lambda _, *args, **kwargs: submit(_collection, *args, **kwargs),
    )
    try:
        scheduler.jobs._start_job(SimpleNamespace(id=1))
        result = scheduler.worker.future.result(timeout=15)
        assert result.output_path is None
        scheduler._poll()
        assert scheduler.worker.executor is executor
        assert scheduler.worker._cloud_pid is None
        client.end_job.assert_called_once()
    finally:
        scheduler._shutdown()
    assert (tmp_path / "normal-exit").read_text() == "exited"


@pytest.mark.skipif(
    sys.platform != "linux" or os.getpid() != 1,
    reason="adopted children must be reaped by the scheduler as Linux PID 1",
)
@pytest.mark.parametrize("method", ["spawn", "fork"])
@pytest.mark.parametrize("outcome", ["accepted", "end-retry", "live-loss"])
def test_death_and_claim_loss_reap_before_cleanup(
    scheduler, monkeypatch, tmp_path, method, outcome
):
    scheduler, client = scheduler
    monkeypatch.setenv("CLOUD_WORKER_TEST_CHILDREN", "1")
    monkeypatch.setenv("CLOUD_WORKER_TEST_METHOD", method)
    clock = Clock()
    monkeypatch.setattr(cloud_jobs, "time", clock)
    events = []
    end_attempts = 0

    def end(job, result, **kwargs):
        nonlocal end_attempts
        assert job == JOB_ID
        if kwargs["before_attempt"] is not None:
            kwargs["before_attempt"]()
        events.append("end")
        end_attempts += 1
        if outcome == "end-retry" and end_attempts == 1:
            # Match the synchronous /end retry boundary, with no heartbeat in flight.
            clock.now += 2
            if kwargs["before_attempt"] is not None:
                kwargs["before_attempt"]()
            events.append("end")

    def heartbeat(job, **kwargs):
        events.append("heartbeat")
        if outcome == "live-loss":
            raise BloodHoundHTTPError("claim lost", 404)

    client.end_cloud_collector_job.side_effect = end
    client.heartbeat_cloud_collector_job.side_effect = heartbeat
    scheduler.jobs.run_claimed_job(JOB_ID, {"sources": {}}, {})
    future = scheduler.worker.future
    (process,) = scheduler.worker.executor._processes.values()
    children = []
    try:
        _wait_until(
            lambda: (
                len(list(tmp_path.glob("child-*.pid"))) == 4
                and all(path.stat().st_size for path in tmp_path.glob("child-*.pid"))
            )
        )
        children = [int(path.read_text()) for path in tmp_path.glob("child-*.pid")]
        assert all(os.getpgid(pid) == process.pid for pid in children)
        remove_output = scheduler.worker._remove_output

        def cleanup(path):
            assert all(not psutil.pid_exists(pid) for pid in children)
            remove_output(path)

        monkeypatch.setattr(scheduler.worker, "_remove_output", cleanup)
        if outcome == "live-loss":
            clock.now = 300
        else:
            process.kill()
            _wait_until(
                lambda: all(psutil.Process(pid).ppid() == 1 for pid in children)
            )
            if method == "fork":
                assert not future.done(), (
                    "the fixture must hide death from the executor"
                )
            _wait_until(lambda: scheduler.worker.done)
            clock.now = 299
        scheduler._poll()

        expected = {
            "accepted": ["end"],
            "end-retry": ["end", "end"],
            "live-loss": ["heartbeat"],
        }
        assert events == expected[outcome]
        assert all(not psutil.pid_exists(pid) for pid in children)
        assert scheduler.worker.job_running is None
        assert scheduler.jobs.next_heartbeat_at is None
        assert scheduler.jobs._pending_worker_failure is None
        clock.now = 1200
        scheduler._poll()
        assert events == expected[outcome]
        # The replacement executor can run the next job after teardown.
        monkeypatch.setenv("CLOUD_WORKER_TEST_CHILDREN", "0")
        replacement = scheduler.worker.executor
        submit = replacement.submit
        monkeypatch.setattr(
            replacement,
            "submit",
            lambda _, *args, **kwargs: submit(_collection, *args, **kwargs),
        )
        scheduler.jobs.run_claimed_job(JOB_ID, {"sources": {}}, {})
        scheduler.worker.future.result(timeout=15)
        _wait_until(lambda: scheduler.worker.done)
        scheduler._poll()
        assert scheduler.worker.job_running is None
    finally:
        for pid in children:
            if psutil.pid_exists(pid):
                os.kill(pid, signal.SIGKILL)
                try:
                    os.waitpid(pid, 0)
                except ChildProcessError:
                    pass


def test_failed_teardown_does_not_release_claim(scheduler, monkeypatch):
    scheduler, client = scheduler
    scheduler.jobs.run_claimed_job(JOB_ID, {"sources": {}}, {})
    future = scheduler.worker.future
    result = future.result(timeout=15)
    scheduler.jobs._claim_lost = True
    with monkeypatch.context() as patch:
        patch.setattr(worker, "_reap_cloud_group", Mock(side_effect=TimeoutError))
        scheduler._poll()
        scheduler._poll()
        assert scheduler.worker.job_running == JOB_ID
        assert scheduler.jobs._claim_lost
        assert result.output_path.exists()
        client.end_cloud_collector_job.assert_not_called()
        client.heartbeat_cloud_collector_job.assert_not_called()

    # A retry may release the slot only once teardown actually succeeds.
    scheduler._poll()
    assert scheduler.worker.job_running is None
    assert not result.output_path.exists()
    client.end_cloud_collector_job.assert_not_called()


@pytest.mark.skipif(sys.platform != "linux", reason="POSIX result pipe framing")
def test_death_during_result_write_does_not_block_cleanup(
    scheduler, monkeypatch, tmp_path
):
    scheduler, client = scheduler
    monkeypatch.setenv("CLOUD_WORKER_TEST_PARTIAL", "1")
    scheduler.jobs.run_claimed_job(JOB_ID, {"sources": {}}, {})
    _wait_until(lambda: (tmp_path / "partial-result").exists())
    process = scheduler.worker._cloud_process
    assert process is not None
    process.kill()
    # The manager is blocked in recv; observing the worker itself must unblock it.
    faulthandler.dump_traceback_later(20, exit=True)
    try:
        _wait_until(lambda: scheduler.worker.done)
        scheduler._poll()
    finally:
        faulthandler.cancel_dump_traceback_later()
    assert scheduler.worker.job_running is None
    client.end_cloud_collector_job.assert_called_once()

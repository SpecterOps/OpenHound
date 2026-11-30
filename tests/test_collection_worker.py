import faulthandler
import json
import os
import shutil
import signal
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from multiprocessing.connection import wait
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import dlt
import psutil
import pytest
from dlt.common.runners.pool_runner import PoolRunnerConfiguration, create_pool

from openhound.core.clients.bloodhound_enterprise import JobStatus, ManagedJobOutcome
from openhound.scheduler import service, worker

COLLECTOR = "worker_test"


def _wait_for(predicate):
    deadline = time.monotonic() + 20
    while not predicate():
        assert time.monotonic() < deadline, "timed out waiting for worker"
        time.sleep(0.01)


def _blocked_normalizer(ready):
    Path(ready).write_text(str(os.getpid()))
    time.sleep(120)


def _collect_test_extension(collector, job_id, *args, **kwargs):
    """Use the real worker and pipeline with a small, spawn-safe test extension."""
    directory = Path(os.environ["COLLECTION_WORKER_TEST_DIR"])
    phases = {}
    load_info = SimpleNamespace(raise_on_failed_jobs=lambda: None, load_packages=[])

    def phase(suffix, path):
        pipeline = dlt.pipeline(pipeline_name=f"{collector}_{suffix}")
        phases[suffix] = [str(path), pipeline.working_dir]
        return load_info

    def collect(output_path, **_):
        return phase("collect", output_path)

    def preprocess(output_file, **_):
        return phase("preproc", output_file)

    def convert(input_path, method, output_path=None, **_):
        phase("convert", input_path)
        phases["method"] = method.value
        phases["output"] = str(output_path) if output_path is not None else None
        (directory / f"{job_id}.json").write_text(json.dumps(phases))
        if output_path is not None:
            (output_path / "graph.json").write_text("staged graph")
        if job_id == "crash":
            # DLT's fork executor inherits the outer executor's exit pipe.
            with create_pool(
                PoolRunnerConfiguration(
                    pool_type="process", start_method="fork", workers=1
                )
            ) as pool:
                pool.submit(_blocked_normalizer, directory / "normalizer.pid").result()
        if job_id in ("failed", 2):
            raise RuntimeError("conversion failed")
        return load_info

    extension = SimpleNamespace(
        name=collector,
        package_version="test",
        collector=collect,
        preprocessor=preprocess,
        converter=convert,
    )
    worker.CollectorManager.from_entrypoint = lambda: SimpleNamespace(
        collectors=[extension]
    )
    return worker._subprocess_collect(collector, job_id, *args, **kwargs)


def _available(client, managed, job_id=None):
    if managed:
        jobs = []
        if job_id is not None:
            now = datetime.now(UTC)
            job = SimpleNamespace(
                id=job_id,
                job_key=COLLECTOR,
                status="claimed",
                claimed_by="worker-test",
                claimed_at=now,
                claim_expires_at=now + timedelta(minutes=5),
                params={"test": {"enabled": True}},
            )
            jobs.append(job)
            client.claim_managed_job.return_value = job
        client.available_collector_jobs.return_value = SimpleNamespace(
            data=SimpleNamespace(jobs=jobs)
        )
    else:
        client.jobs_available = SimpleNamespace(
            data=[] if job_id is None else [SimpleNamespace(id=job_id)]
        )


@pytest.fixture
def scheduler(monkeypatch, tmp_path):
    client = Mock()
    client.management_available.data = []
    monkeypatch.setattr(service, "BloodHoundEnterprise", lambda **_: client)
    monkeypatch.setattr(worker, "_subprocess_collect", _collect_test_extension)
    monkeypatch.setattr(
        worker,
        "tempfile",
        SimpleNamespace(
            mkdtemp=lambda **kwargs: tempfile.mkdtemp(dir=tmp_path, **kwargs)
        ),
    )
    monkeypatch.setenv("OPENHOUND__RUNS_DIRECTORY", "")
    monkeypatch.setenv("COLLECTION_WORKER_TEST_DIR", str(tmp_path))
    monkeypatch.setenv("PIPELINES_DIR", str(tmp_path / "configured-pipelines"))
    monkeypatch.chdir(tmp_path)
    schedulers = []

    def make(managed):
        scheduler = service.Service(
            "https://bhe.example.test", "key", "id", COLLECTOR, managed=managed
        )
        schedulers.append(scheduler)
        if managed:
            monkeypatch.setattr(
                scheduler.jobs, "_load_managed_credentials", lambda job: ({}, {})
            )
        return scheduler, client

    yield make
    for scheduler in schedulers:
        scheduler.worker.close()


@pytest.mark.parametrize(
    ("managed", "job_id", "exited_after_result"),
    [
        (False, 1, False),
        (False, 2, False),
        (True, "success", False),
        (True, "failed", False),
        (True, "staged", True),
    ],
    ids=[
        "standard-success",
        "standard-failure",
        "cloud-success",
        "cloud-failure",
        "cloud-exited-with-result",
    ],
)
def test_scheduler_worker_completion(
    scheduler, tmp_path, managed, job_id, exited_after_result
):
    scheduler, client = scheduler(managed)
    _available(client, managed, job_id)
    scheduler._poll()
    future = scheduler.worker.future
    failed = job_id in (2, "failed")
    assert (future.exception(timeout=20) is not None) == failed
    phases = json.loads((tmp_path / f"{job_id}.json").read_text())

    if managed:
        graph = Path(phases["output"])
        workspace = graph.parent
        assert graph == workspace / "graph"
        assert Path(phases["collect"][0]) == workspace / "raw"
        assert Path(phases["preproc"][0]) == workspace / "lookup.duckdb"
        assert Path(phases["convert"][0]) == workspace / "raw" / COLLECTOR
        assert phases["method"] == "write"
        pipelines = workspace / "pipelines"
        client.start_collector_job.assert_called_once_with(job_id)

        def check_upload(upload_job_id, data):
            assert upload_job_id == job_id
            assert data.read() == b"staged graph"

        client.upload_collector_job_data.side_effect = check_upload
    else:
        assert phases["output"] is None
        assert phases["collect"][0] == "/tmp/openhound"
        assert phases["preproc"][0] == "lookup.duckdb"
        assert phases["method"] == "ingest"
        pipelines = tmp_path / "configured-pipelines"
        client.start_job.assert_called_once_with(job_id)
    for suffix in ("collect", "preproc", "convert"):
        assert Path(phases[suffix][1]) == pipelines / f"{COLLECTOR}_{suffix}"

    if exited_after_result:
        (process,) = scheduler.worker.executor._processes.values()
        process.kill()
        assert wait([process.sentinel], timeout=10)
    _available(client, managed)
    scheduler._poll()

    if managed:
        assert not workspace.exists()
        expected = ManagedJobOutcome.FAILED if failed else ManagedJobOutcome.SUCCEEDED
        assert client.end_managed_job.call_args.args == (job_id, expected)
        assert client.upload_collector_job_data.call_count == (0 if failed else 1)
        client.heartbeat_collector_job.assert_not_called()
    else:
        expected = JobStatus.FAILED if failed else JobStatus.COMPLETE
        assert client.end_job.call_args.args[0] == expected
        assert pipelines.is_dir()
    assert scheduler.worker.job_running is None


def test_cloud_abort_retains_saved_run(scheduler, tmp_path, monkeypatch):
    runs = tmp_path / "runs"
    monkeypatch.setenv("OPENHOUND__RUNS_DIRECTORY", str(runs))
    scheduler, client = scheduler(True)
    _available(client, True, "saved")
    scheduler._poll()
    result = scheduler.worker.future.result(timeout=20)

    scheduler.jobs._abort_managed_job("saved")

    (run,) = runs.iterdir()
    assert (run / "run.json").is_file()
    assert (run / "pipelines" / f"{COLLECTOR}_convert").is_dir()
    assert result.data_files[0].read_text() == "staged graph"
    assert not list(tmp_path.glob("openhound-job-*"))
    assert scheduler.worker.job_running is None
    client.end_managed_job.assert_not_called()


@pytest.mark.skipif(
    sys.platform != "linux" or os.getpid() != 1,
    reason="run pytest as PID 1 in a Linux container without --init",
)
def test_pid1_reaps_forked_dlt_child_before_workspace_cleanup_and_next_job(
    scheduler, tmp_path, monkeypatch
):
    scheduler, client = scheduler(True)
    _available(client, True, "crash")
    scheduler._poll()
    original_executor = scheduler.worker.executor
    (process,) = original_executor._processes.values()
    pid_file = tmp_path / "normalizer.pid"
    _wait_for(lambda: pid_file.exists() and pid_file.stat().st_size > 0)
    child_pid = int(pid_file.read_text())
    child = psutil.Process(child_pid)
    workspace = Path(json.loads((tmp_path / "crash.json").read_text())["output"]).parent
    future = scheduler.worker.future
    remove = shutil.rmtree

    def check_cleanup(path, *args, **kwargs):
        if path == workspace:
            assert not psutil.pid_exists(child_pid), "cleanup ran before orphan reaping"
            assert process.exitcode == -signal.SIGKILL
        return remove(path, *args, **kwargs)

    def check_next_job(job_id):
        assert job_id == "next"
        assert not psutil.pid_exists(child_pid)
        assert not workspace.exists()

    try:
        process.kill()
        _wait_for(lambda: child.ppid() == 1)
        assert child.is_running()
        assert wait([process.sentinel], timeout=0.1) == []
        assert not future.done(), "inherited exit pipe should still hide the crash"

        monkeypatch.setattr(worker.shutil, "rmtree", check_cleanup)
        client.start_collector_job.side_effect = check_next_job
        _available(client, True, "next")
        faulthandler.dump_traceback_later(30, exit=True)
        try:
            scheduler._poll()
        finally:
            faulthandler.cancel_dump_traceback_later()

        client.end_managed_job.assert_called_once_with(
            "crash",
            ManagedJobOutcome.FAILED,
            failure_message=f"Collection worker for '{COLLECTOR}' was terminated abruptly",
        )
        assert scheduler.worker.executor is not original_executor
        assert scheduler.worker.job_running == "next"
        scheduler.worker.future.result(timeout=20)
        _available(client, True)
        scheduler._poll()
        assert client.end_managed_job.call_args.args == (
            "next",
            ManagedJobOutcome.SUCCEEDED,
        )
        client.heartbeat_collector_job.assert_not_called()
    finally:
        # Prevent the deliberately stranded child from hanging baseline teardown.
        if psutil.pid_exists(child_pid):
            os.kill(child_pid, signal.SIGKILL)
            os.waitpid(child_pid, 0)

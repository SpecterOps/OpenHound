"""Run a single collection and hand its result back to the job handler."""

import logging
import multiprocessing
import os
import shutil
import signal
import tempfile
import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import nullcontext
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from threading import Thread
from typing import Any, BinaryIO

import dlt
import psutil

import openhound
import openhound.core.logging as openhound_logging
from openhound.core.manager import CollectorManager
from openhound.core.runs import RunWorkspace, SavedRun
from openhound.scheduler import dataflow
from openhound.scheduler.configuration import (
    JobEnvironment,
    ManagedConfigurationError,
    job_environment,
    managed_job_configuration,
)
from openhound.scheduler.credentials import managed_collection_configuration
from openhound.scheduler.status import (
    SchedulerStatus,
    receive_worker_phases,
    report_worker_phase,
)

# Keep the scheduler's existing log category for collection diagnostics.
logger = logging.getLogger("openhound.scheduler.service")


class ExtensionNotFoundError(Exception):
    """Raised when the configured collector extension cannot be found."""


@dataclass
class Result:
    results: dict
    job_id: int | str
    output_path: Path | None = None
    data_files: list[Path] = field(default_factory=list)
    uploaded_files: int = 0
    saved_run: bool = False

    def deliver_staged_files(self, send_file: Callable[[BinaryIO], None]) -> bool:
        """Send the remaining files, returning False if a staged file is missing."""
        while self.uploaded_files < len(self.data_files):
            data_file = self.data_files[self.uploaded_files]
            try:
                data = data_file.open("rb")
            except FileNotFoundError:
                return False
            with data:
                send_file(data)
            self.uploaded_files += 1
        return True


def _subprocess_collect(
    collector_name: str,
    job_id: int | str,
    params: dict[str, Any] | None = None,
    secrets: dict[str, Any] | None = None,
    managed: bool = False,
    environment: JobEnvironment | None = None,
    *,
    on_phase: Callable[[str], None] | None = None,
    workspace: Path | None = None,
) -> Result:
    """Run the DLT pipeline for the specified collector in a subprocess.

    Loads the collector by name from Python entrypoints. Managed jobs stage
    OpenGraph files for delivery after collection completes.
    """
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    # Context and redaction surround imports, configuration, pipeline setup, and
    # failure diagnostics. The queue handler applies them before serialization.
    values = (*_credential_log_values(secrets), *_credential_log_values(environment))
    with (
        openhound_logging.worker_log_context(job_id, collector_name),
        openhound_logging.redact_log_values(values),
        job_environment(environment or {}),
    ):
        try:
            return _configured_worker_collect(
                collector_name, job_id, params, secrets, managed, on_phase, workspace
            )
        except ManagedConfigurationError:
            # AWS failures were diagnosed inside the SDK logging controls;
            # configuration-resolution failures deliberately omit their values.
            logger.exception("Worker configuration or collection failed")
            raise
        except ExtensionNotFoundError:
            logger.exception("Collection worker could not load extension")
            raise
        except Exception:
            logger.exception("Collection worker failed")
            if managed:
                raise ManagedConfigurationError(
                    "Managed collection failed; check worker logs"
                ) from None
            raise


def _credential_log_values(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _credential_log_values(item)
    elif isinstance(value, list):
        for item in value:
            yield from _credential_log_values(item)


def _configured_worker_collect(
    collector_name: str,
    job_id: int | str,
    params: dict[str, Any] | None,
    secrets: dict[str, Any] | None,
    managed: bool,
    on_phase: Callable[[str], None] | None = None,
    workspace: Path | None = None,
) -> Result:
    configured = params is not None or secrets is not None
    # Retain SDK logging and source-credential isolation; authentication belongs
    # entirely to the extension.
    # TODO: Revisit job-key branching after the platform-wide credential delivery
    #  design is agreed; worker isolation and safe logging remain platform-owned.
    configure = (
        managed_collection_configuration
        if managed and collector_name == "aws"
        else managed_job_configuration
    )
    configuration = (
        configure(params or {}, secrets or {}) if configured else nullcontext()
    )
    # Install configuration before importing collectors or constructing pipelines:
    # both can resolve DLT settings. Always remove it, including on worker failure.
    with configuration:
        return _collect_in_worker(collector_name, job_id, managed, on_phase, workspace)


def _collect_in_worker(
    collector_name: str,
    job_id: int | str,
    managed: bool,
    on_phase: Callable[[str], None] | None = None,
    workspace: Path | None = None,
) -> Result:
    available_collectors = CollectorManager.from_entrypoint()

    for collector in available_collectors.collectors:
        if collector.name == collector_name:  # pyright: ignore[reportAttributeAccessIssue]
            collector_version = getattr(collector, "package_version", None)
            log_fields = {
                "collector_extension": collector.name,
                "collector_extension_version": (
                    collector_version
                    or (
                        str(collector.metadata.version)
                        if collector.metadata is not None
                        else "unknown"
                    )
                ),
                "openhound_version": openhound.__version__,
                "job_id": job_id,
            }
            logger.info(
                "Subprocess running collection '%s' for job %s",
                collector_name,
                job_id,
                extra=log_fields,
            )
            runs_directory = dlt.config.get("openhound.runs_directory", str)
            if runs_directory is None:
                # Image defaults must not override explicit TOML or environment settings.
                runs_directory = os.environ.get("OPENHOUND_DEFAULT_RUNS_DIRECTORY")
            saved_run = (
                SavedRun.create(
                    Path(runs_directory),
                    collector=collector.name,
                    collector_version=collector_version,
                    job_id=job_id,
                    mode="write" if managed else "ingest",
                    bhe_url=dlt.config.get("destination.bloodhoundenterprise.url", str),
                )
                if runs_directory
                else None
            )
            output_path = None
            options: dict[str, Any] = {}
            if saved_run:
                options["saved_run"] = saved_run
                logger.info(
                    "Persisting job %s in saved run %s", job_id, saved_run.directory
                )
            if managed:
                if saved_run is not None:
                    output_path = saved_run.graph
                else:
                    assert workspace is not None, (
                        "Managed collection requires a workspace"
                    )
                    temporary_run = RunWorkspace(workspace, collector.name)
                    options["workspace"] = temporary_run
                    output_path = temporary_run.graph
                output_path.mkdir(exist_ok=True)
                options["output_path"] = output_path
            if on_phase is not None:
                options["on_phase"] = on_phase
            results = dataflow.pipeline(extension=collector, **options)
            logger.info(
                "Collection for job %s completed successfully.",
                job_id,
                extra=log_fields,
            )
            return Result(
                results=results,
                job_id=job_id,
                output_path=output_path,
                data_files=sorted(output_path.glob("*.json")) if output_path else [],
                saved_run=saved_run is not None,
            )

    logger.error(f"Collector '{collector_name}' not found in available collectors.")
    raise ExtensionNotFoundError(f"Collector '{collector_name}' not found.")


def _initialize_worker(log_queue: Any, log_level: int) -> None:
    # DLT can fork; give those children a group owned by this job.
    if hasattr(os, "setsid"):
        os.setsid()
    openhound_logging.configure_worker_logging(log_queue, log_level)


def _worker_exited(pid: int) -> bool:
    # A forked descendant can hold the executor's sentinel pipe open. Observe
    # the actual exit without consuming the status that multiprocessing joins on.
    if hasattr(os, "waitid"):
        try:
            return (
                os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                is not None
            )
        except ChildProcessError:
            return True  # The executor already joined it.
    try:
        return psutil.Process(pid).status() == psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return True


def _kill_group(pgid: int) -> bool:
    if hasattr(os, "killpg"):
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except PermissionError:
            # macOS can return EPERM for a group containing only zombies.
            if _group_has_live_processes(pgid):
                raise
        else:
            return True
    return False


def _reap_group(pgid: int) -> None:
    while _kill_group(pgid):
        try:
            # Reap only this job's children. In a container running as PID 1
            # this includes DLT processes adopted after the worker died.
            os.waitpid(-pgid, 0)
        except ChildProcessError:
            # An external init may still have zombies to reap. Only wait for
            # group members that could still access the workspace.
            if os.getpid() != 1 and not _group_has_live_processes(pgid):
                return
            # An intermediate parent may still be exiting, before its children
            # are reparented to PID 1.
            time.sleep(0.01)


def _group_has_live_processes(pgid: int) -> bool:
    for process in psutil.process_iter():
        try:
            if (
                os.getpgid(process.pid) == pgid
                and process.status() != psutil.STATUS_ZOMBIE
            ):
                return True
        except (ProcessLookupError, psutil.NoSuchProcess):
            continue
    return False


class CollectionWorker:
    """Own the process pool and the result until its job handler releases it."""

    def __init__(self, collector_name: str, status: SchedulerStatus | None = None):
        self.collector_name = collector_name
        self.status = status
        self.job_running: int | str | None = None
        self.future: Future[Result] | None = None
        self._workspace: Path | None = None
        # The worker PID is also the process-group ID after initialization.
        self._worker_pid: int | None = None
        self._executor_stopped = False
        self._phase_queue: Any = None
        self._phase_listener: Thread | None = None
        self._worker_context = multiprocessing.get_context("spawn")
        self._worker_logging = openhound_logging.WorkerLogRouter(self._worker_context)
        try:
            self.executor = self._create_executor()
            if status is not None:
                manager = self._worker_logging.manager
                assert manager is not None
                self._phase_queue = manager.Queue()
                self._phase_listener = Thread(
                    target=receive_worker_phases,
                    args=(self._phase_queue, status),
                    name="openhound-worker-phases",
                    daemon=True,
                )
                self._phase_listener.start()
        except BaseException:
            self._worker_logging.close()
            raise

    def _create_executor(self) -> ProcessPoolExecutor:
        return ProcessPoolExecutor(
            max_workers=1,
            mp_context=self._worker_context,
            initializer=_initialize_worker,
            initargs=(self._worker_logging.queue, logging.getLogger().level),
        )

    def _stop_executor(self) -> None:
        if self._executor_stopped:
            return
        processes = self.executor._processes or {}
        if self._worker_pid is None:
            self._worker_pid = next(iter(processes), None)
        pid = self._worker_pid
        if pid is not None:
            process = processes.get(pid)
            if process is not None and not _worker_exited(pid):
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            _kill_group(pid)
            # If the worker died during a result write, close the parent's
            # copy as well so the manager can see EOF rather than block in recv.
            result_queue = self.executor._result_queue
            if result_queue is not None:
                result_queue._writer.close()
        self.executor.shutdown(wait=True, cancel_futures=True)
        if pid is not None:
            _reap_group(pid)
        self._executor_stopped = True

    def _reset_executor(self) -> None:
        self._stop_executor()
        self.executor = self._create_executor()
        self._executor_stopped = False
        if self.job_running is None:
            self._worker_pid = None

    def ensure_idle(self) -> None:
        if self.job_running is not None:
            raise RuntimeError(f"Job {self.job_running} is already running")

    def start(
        self,
        job_id: int | str,
        *,
        report_failure: Callable[[str], object],
        params: dict[str, Any] | None = None,
        secrets: dict[str, Any] | None = None,
        managed: bool = False,
        environment: JobEnvironment | None = None,
        attempt: str | None = None,
    ) -> None:
        """Submit collection after the handler has confirmed the job is running."""
        self.job_running = job_id
        options: dict[str, Any] = {}
        if attempt is not None and self.status is not None:
            options["on_phase"] = partial(
                report_worker_phase, self._phase_queue, attempt
            )
        try:
            if managed:
                # Storage settings are resolved inside the worker. Allocate a
                # fallback the parent can clean even if no result comes back.
                self._workspace = Path(
                    tempfile.mkdtemp(prefix="openhound-job-")
                ).resolve()
                options["workspace"] = self._workspace
            self.future = self.executor.submit(
                _subprocess_collect,
                self.collector_name,
                job_id,
                dict(params or {}) if managed else None,
                dict(secrets or {}) if managed else None,
                *((True,) if managed else ()),
                *((dict(environment),) if managed and environment else ()),
                **options,
            )
            # There is one task per executor. Without automatic worker
            # replacement this mapping keeps the original worker after exit.
            self._worker_pid = next(iter(self.executor._processes), None)
        except BrokenProcessPool:
            logger.exception("Failed to submit job %s: process pool is broken.", job_id)
            try:
                self._stop_executor()
                report_failure(
                    f"Failed to start collector '{self.collector_name}': worker pool was broken"
                )
            finally:
                self.release()
        except Exception as error:
            logger.error(
                "Failed to submit job %s.",
                job_id,
                extra={"job_id": job_id, "error_type": type(error).__name__},
            )
            try:
                self._stop_executor()
                report_failure(f"Failed to start collector '{self.collector_name}'")
            finally:
                self.release()
            raise
        else:
            if attempt is not None and self.status is not None:
                self.future.add_done_callback(
                    partial(self._worker_finished, self.status, attempt)
                )

    @staticmethod
    def _worker_finished(
        status: SchedulerStatus, attempt: str, future: Future[Result]
    ) -> None:
        awaiting_upload = (
            not future.cancelled()
            and future.exception() is None
            and bool(future.result().data_files)
        )
        status.worker_finished(attempt, awaiting_upload)

    @property
    def done(self) -> bool:
        """Check completion, including exits the executor has not noticed."""
        if self.future is None:
            return False
        if (
            not self.future.done()
            and self._worker_pid is not None
            and _worker_exited(self._worker_pid)
        ):
            # Unblock the executor so it can deliver a buffered result or
            # report a broken pool. An exited process alone isn't failure.
            self._stop_executor()
        return self.future.done()

    def completed_result(self) -> tuple[Result | None, str | None]:
        """Read the worker result or a safe failure message, retaining it for retries."""
        future = self.future
        assert future is not None
        if self._worker_pid is not None:
            self._stop_executor()
        try:
            result = future.result()
        except ExtensionNotFoundError:
            logger.error(
                f"Collector '{self.collector_name}' not found. Marking job as failed."
            )
            failure = f"Collector '{self.collector_name}' not found"
        except ManagedConfigurationError as error:
            failure = str(error)
            logger.error(
                "Managed job %s configuration is invalid: %s",
                self.job_running,
                failure,
                extra={
                    "job_id": self.job_running,
                    "collector_extension": self.collector_name,
                },
            )
        except BrokenProcessPool:
            logger.error("Collection worker was terminated abruptly.")
            self._stop_executor()
            failure = (
                f"Collection worker for '{self.collector_name}' was terminated abruptly"
            )
        except Exception as error:  # noqa: BLE001 - any worker error must end the job
            logger.error(
                "Collection subprocess failed.",
                extra={"error_type": type(error).__name__},
            )
            failure = (
                f"Unexpected error while running '{self.collector_name}' collector"
            )
        else:
            logger.info(f"Job {result.job_id} completed successfully, notifying BHE.")
            return result, None
        # Reporting may be retried, but a failed collection has no staged result.
        self._remove_output(self._workspace)
        self._workspace = None
        return None, failure

    def release(self, result: Result | None = None) -> None:
        """Discard the finished job and any staged output supplied by its handler."""
        if self._worker_pid is not None:
            self._stop_executor()
        if self._executor_stopped:
            self._reset_executor()
        self._discard_job(result)

    def _discard_job(self, result: Result | None) -> None:
        output = result.output_path if result is not None else None
        if (
            output is not None
            and self._workspace
            and output.is_relative_to(self._workspace)
        ):
            output = None  # The whole fallback workspace is removed below.
        self._remove_output(output)
        self._remove_output(self._workspace)
        self._workspace = None
        self._worker_pid = None
        self.future = None
        self.job_running = None

    def _remove_output(self, path: Path | None) -> None:
        if path is not None:
            try:
                shutil.rmtree(path)
            except FileNotFoundError:
                pass
            except OSError:
                logger.exception(
                    "Unable to remove output for job %s.", self.job_running
                )

    def abort(self) -> None:
        """Kill and reap the worker, discard its result, and replace the pool."""
        self._stop_executor()
        self.release(self._discardable_result())

    def _discardable_result(self) -> Result | None:
        future = self.future
        if (
            future is not None
            and future.done()
            and not future.cancelled()
            and future.exception() is None
        ):
            result = future.result()
            # Normal delivery can remove the saved run's staging directory.
            # An abort should leave it with the rest of the saved run.
            if not result.saved_run:
                return result
        return None

    def close(self) -> None:
        try:
            self._stop_executor()
            self._discard_job(self._discardable_result())
        finally:
            try:
                if self._phase_listener is not None:
                    try:
                        self._phase_queue.put(None)
                    except (OSError, EOFError):
                        logger.warning("Could not stop the worker phase queue")
                    self._phase_listener.join(timeout=2)
                    self._phase_listener = None
            finally:
                self._worker_logging.close()

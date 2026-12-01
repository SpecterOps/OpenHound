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
from queue import Empty
from threading import Thread
from typing import Any, BinaryIO
from uuid import uuid4

import dlt
import psutil

import openhound
import openhound.core.logging as openhound_logging
from openhound.core.manager import CollectorManager
from openhound.core.runs import SavedRun
from openhound.scheduler import dataflow
from openhound.scheduler.configuration import (
    CloudConfigurationError,
    JobEnvironment,
    cloud_job_configuration,
    job_environment,
)
from openhound.scheduler.credentials import cloud_collection_configuration
from openhound.scheduler.status import (
    SchedulerStatus,
    receive_worker_phases,
    report_worker_phase,
)

# Keep the scheduler's existing log category for collection diagnostics.
logger = logging.getLogger("openhound.scheduler.service")


class ExtensionNotFoundError(Exception):
    """Raised when the configured collector extension cannot be found."""


class _WorkerStartError(Exception):
    """A worker launch failure with a message safe to report to BHE."""


@dataclass
class Result:
    results: dict
    job_id: int | str
    output_path: Path | None = None
    data_files: list[Path] = field(default_factory=list)
    uploaded_files: int = 0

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
    cloud_collection: bool = False,
    environment: JobEnvironment | None = None,
    *,
    on_phase: Callable[[str], None] | None = None,
    on_staging: Callable[[Path | int], None] | None = None,
) -> Result:
    """Run the DLT pipeline for the specified collector in a subprocess.

    Loads the collector by name from Python entrypoints. Cloud Collection jobs stage
    OpenGraph files for delivery after collection completes.
    """
    if (
        cloud_collection
        and multiprocessing.parent_process() is not None
        and hasattr(os, "setpgid")
    ):
        # DLT subprocesses inherit the worker's group so abort can stop them too.
        os.setpgid(0, 0)
        if on_staging is not None:
            # Register the group before collection can create any descendants.
            on_staging(os.getpid())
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
                collector_name,
                job_id,
                params,
                secrets,
                cloud_collection,
                on_phase=on_phase,
                on_staging=on_staging,
            )
        except CloudConfigurationError:
            # AWS failures were diagnosed inside the SDK logging controls;
            # configuration-resolution failures deliberately omit their values.
            logger.exception("Worker configuration or collection failed")
            raise
        except ExtensionNotFoundError:
            logger.exception("Collection worker could not load extension")
            raise
        except Exception:
            logger.exception("Collection worker failed")
            if cloud_collection:
                raise CloudConfigurationError(
                    "Cloud Collection failed; check worker logs"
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
    cloud_collection: bool,
    *,
    on_phase: Callable[[str], None] | None,
    on_staging: Callable[[Path | int], None] | None,
) -> Result:
    configured = params is not None or secrets is not None
    # Retain SDK logging and source-credential isolation; authentication belongs
    # entirely to the extension.
    # TODO: Revisit job-key branching after the platform-wide credential delivery
    #  design is agreed; worker isolation and safe logging remain platform-owned.
    configure = (
        cloud_collection_configuration
        if cloud_collection and collector_name == "aws"
        else cloud_job_configuration
    )
    configuration = (
        configure(params or {}, secrets or {}) if configured else nullcontext()
    )
    # Install configuration before importing collectors or constructing pipelines:
    # both can resolve DLT settings. Always remove it, including on worker failure.
    with configuration:
        return _collect_in_worker(
            collector_name, job_id, cloud_collection, on_phase, on_staging=on_staging
        )


def _collect_in_worker(
    collector_name: str,
    job_id: int | str,
    cloud_collection: bool,
    on_phase: Callable[[str], None] | None = None,
    *,
    on_staging: Callable[[Path | int], None] | None = None,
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
                    mode="write" if cloud_collection else "ingest",
                    bhe_url=dlt.config.get("destination.bloodhoundenterprise.url", str),
                )
                if runs_directory
                else None
            )
            output_path = None
            if cloud_collection:
                output_path = (
                    saved_run.graph
                    if saved_run
                    else Path(tempfile.gettempdir(), f"openhound-job-{uuid4().hex}")
                )
            if saved_run:
                logger.info(
                    "Persisting job %s in saved run %s", job_id, saved_run.directory
                )
            try:
                options: dict[str, Any] = {}
                if output_path is not None or saved_run is not None:
                    options["output_path"] = output_path
                if output_path is not None and on_staging is not None:
                    # Publish before allocation, even if collection never returns.
                    on_staging(output_path)
                if cloud_collection and saved_run is None:
                    assert output_path is not None
                    output_path.mkdir(mode=0o700)
                if saved_run is not None:
                    options["saved_run"] = saved_run
                if on_phase is not None:
                    options["on_phase"] = on_phase
                results = dataflow.pipeline(extension=collector, **options)
            except BaseException:
                if output_path is not None and saved_run is None:
                    shutil.rmtree(output_path)
                raise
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
            )

    logger.error(f"Collector '{collector_name}' not found in available collectors.")
    raise ExtensionNotFoundError(f"Collector '{collector_name}' not found.")


class CollectionWorker:
    """Own the process pool and the result until its job handler releases it."""

    def __init__(self, collector_name: str, status: SchedulerStatus | None = None):
        self.collector_name = collector_name
        self.status = status
        self.job_running: int | str | None = None
        self.future: Future[Result] | None = None
        self._staged_output: Any = None
        self._cloud_pid: int | None = None
        self._cloud_group: int | None = None
        self._cloud_process: multiprocessing.process.BaseProcess | None = None
        self._cloud_stopped = False
        self._cloud_stage: Path | None = None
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
            max_tasks_per_child=1,
            mp_context=self._worker_context,
            initializer=openhound_logging.configure_worker_logging,
            initargs=(self._worker_logging.queue, logging.getLogger().level),
        )

    def _reset_executor(self) -> None:
        try:
            self.executor.shutdown(wait=True, cancel_futures=True)
        except Exception:
            logger.exception("Error shutting down broken executor.")
        self.executor = self._create_executor()

    def ensure_idle(self) -> None:
        if self.job_running is not None:
            raise RuntimeError(f"Job {self.job_running} is already running")

    def start(
        self,
        job_id: int | str,
        *,
        report_failure: Callable[[str], object] | None = None,
        params: dict[str, Any] | None = None,
        secrets: dict[str, Any] | None = None,
        cloud_collection: bool = False,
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
            if cloud_collection:
                manager = self._worker_logging.manager
                assert manager is not None
                # The child registers its process group, then its staging path.
                self._staged_output = manager.Queue()
                options["on_staging"] = self._staged_output.put
            self.future = self.executor.submit(
                _subprocess_collect,
                self.collector_name,
                job_id,
                dict(params or {}) if cloud_collection else None,
                dict(secrets or {}) if cloud_collection else None,
                *((True,) if cloud_collection else ()),
                *((dict(environment),) if cloud_collection and environment else ()),
                **options,
            )
            if cloud_collection:
                # Keep the attempt's process even when the executor replaces it.
                self._cloud_process = next(
                    (
                        process
                        for process in (self.executor._processes or {}).values()
                        if isinstance(process, multiprocessing.process.BaseProcess)
                    ),
                    None,
                )
                if self._cloud_process is not None:
                    self._cloud_pid = self._cloud_process.pid
        except BrokenProcessPool:
            logger.exception("Failed to submit job %s: process pool is broken.", job_id)
            try:
                self._reset_executor()
            except Exception:
                if report_failure is not None:
                    self.release()
                    raise
                logger.exception("Error recreating the collection executor.")
            self._fail_start(
                f"Failed to start collector '{self.collector_name}': worker pool was broken",
                report_failure,
            )
        except Exception as error:
            logger.error(
                "Failed to submit job %s.",
                job_id,
                extra={"job_id": job_id, "error_type": type(error).__name__},
            )
            self._fail_start(
                f"Failed to start collector '{self.collector_name}'", report_failure
            )
            if report_failure is not None:
                raise
        else:
            if attempt is not None and self.status is not None:
                self.future.add_done_callback(
                    partial(self._worker_finished, self.status, attempt)
                )

    def _fail_start(
        self, message: str, report_failure: Callable[[str], object] | None
    ) -> None:
        if report_failure is None:
            # Let the job handler report and retry this like any other result.
            self.future = Future()
            self.future.set_exception(_WorkerStartError(message))
            return
        try:
            report_failure(message)
        finally:
            self.release()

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
        self._read_cloud_resources()
        if self.future is not None and self._cloud_pid is not None:
            exited = _process_exited(self._cloud_pid)
            if not self.future.done() and exited:
                # A forked DLT child can hold the executor's exit pipe open.
                # Stop it so the executor can report the original worker's death.
                self._stop_cloud_executor(force=True)
            elif self.future.done() and not exited:
                # A result is published before multiprocessing runs exit hooks.
                # Keep renewing while the worker closes its files normally.
                return False
        return self.future is not None and self.future.done()

    def _read_cloud_resources(self) -> None:
        if self._staged_output is None:
            return
        while True:
            try:
                resource = self._staged_output.get_nowait()
            except Empty:
                return
            if isinstance(resource, int):
                self._cloud_pid = self._cloud_group = resource
            else:
                self._cloud_stage = resource

    def _stop_cloud_executor(self, *, force: bool) -> None:
        if self._cloud_stopped:
            return
        self._read_cloud_resources()
        process = self._cloud_process
        if process is not None and force:
            try:
                process.kill()
            except ProcessLookupError:
                pass
        # Registration completes before DLT starts, including if the worker died
        # between our first resource read and kill.
        self._read_cloud_resources()
        if self._cloud_group is not None:
            _kill_cloud_group(self._cloud_group)
        if force and self.future is not None and not self.future.done():
            with self.executor._shutdown_lock:
                # Python 3.13 may replace a retiring worker even during shutdown.
                # Prevent that final replacement from inheriting a closed writer.
                self.executor._idle_worker_semaphore.release()
                if not self.future.done() and self.executor._result_queue is not None:
                    # A worker killed halfway through a result leaves recv blocked
                    # unless the parent's copy of the writer is closed as well.
                    self.executor._result_queue._writer.close()
        self.executor.shutdown(wait=True, cancel_futures=True)
        if self._cloud_group is not None:
            _reap_cloud_group(self._cloud_group)
        self._cloud_stopped = True

    def completed_result(self) -> tuple[Result | None, str | None]:
        """Read the worker result or a safe failure message, retaining it for retries."""
        future = self.future
        assert future is not None
        if self._cloud_pid is not None:
            self._stop_cloud_executor(force=False)
        try:
            result = future.result()
        except _WorkerStartError as error:
            return None, str(error)
        except ExtensionNotFoundError:
            logger.error(
                f"Collector '{self.collector_name}' not found. Marking job as failed."
            )
            return None, f"Collector '{self.collector_name}' not found"
        except CloudConfigurationError as error:
            message = str(error)
            logger.error(
                "Cloud Collection job %s configuration is invalid: %s",
                self.job_running,
                message,
                extra={
                    "job_id": self.job_running,
                    "collector_extension": self.collector_name,
                },
            )
            return None, message
        except BrokenProcessPool:
            logger.exception(
                "Collection worker was terminated abruptly; resetting process pool."
            )
            self._reset_executor()
            return None, (
                f"Collection worker for '{self.collector_name}' was terminated abruptly"
            )
        except Exception as error:  # noqa: BLE001 - any worker error must end the job
            logger.error(
                "Collection subprocess failed.",
                extra={"error_type": type(error).__name__},
            )
            return None, (
                f"Unexpected error while running '{self.collector_name}' collector"
            )
        logger.info(f"Job {result.job_id} completed successfully, notifying BHE.")
        return result, None

    def release(self, result: Result | None = None) -> None:
        """Discard the finished job and any staged output supplied by its handler."""
        if self._cloud_pid is not None:
            self._stop_cloud_executor(force=False)
        if result is not None and result.output_path is not None:
            self._remove_output(result.output_path)
        if self._cloud_stopped:
            self.executor = self._create_executor()
        self._staged_output = None
        self._cloud_pid = self._cloud_group = None
        self._cloud_process = None
        self._cloud_stage = None
        self._cloud_stopped = False
        self.future = None
        self.job_running = None

    def _remove_output(self, path: Path) -> None:
        try:
            shutil.rmtree(path)
        except FileNotFoundError:
            pass
        except OSError:
            logger.exception("Unable to remove output for job %s.", self.job_running)
            if self._staged_output is not None:
                raise

    def abort(self) -> None:
        """Kill and reap the worker, discard its result, and replace the pool."""
        self._read_cloud_resources()
        if self._cloud_pid is not None:
            # Fail closed: do not delete staging or free the slot if teardown fails.
            self._stop_cloud_executor(force=True)
            if self._cloud_stage is not None:
                self._remove_output(self._cloud_stage)
            self.release()
            return
        future = self.future
        try:
            processes = list((self.executor._processes or {}).values())
            for process in processes:
                try:
                    if hasattr(os, "killpg") and process.pid is not None:
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass  # The worker may not have entered its group yet.
                        else:
                            continue
                    process.kill()
                except OSError:
                    logger.exception("Unable to kill worker process.")
            self.executor.shutdown(wait=True, cancel_futures=True)
        except Exception:
            logger.exception("Error shutting down executor after claim loss.")
        finally:
            # A completed worker may still have staged output awaiting delivery.
            result = None
            if (
                future is not None
                and future.done()
                and not future.cancelled()
                and future.exception() is None
            ):
                result = future.result()
            if result is None and self._staged_output is not None:
                try:
                    output = self._staged_output.get_nowait()
                except Empty:
                    pass
                except (OSError, EOFError):
                    logger.exception("Unable to read the staged collection path.")
                else:
                    self._remove_output(output)
            if result is None and self._cloud_stage is not None:
                self._remove_output(self._cloud_stage)
            self.release(result)
            self.executor = self._create_executor()

    def close(self) -> None:
        try:
            if self._cloud_pid is not None:
                self._stop_cloud_executor(force=True)
            else:
                self.executor.shutdown(wait=True, cancel_futures=True)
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


def _process_exited(pid: int) -> bool:
    """Observe exit without stealing the executor's child wait status."""
    if hasattr(os, "waitid") and hasattr(os, "WNOWAIT"):
        try:
            return (
                os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                is not None
            )
        except ChildProcessError:
            return True
    try:
        return psutil.Process(pid).status() == psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return True


def _kill_cloud_group(pgid: int) -> None:
    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except PermissionError:
        # macOS can return EPERM for a group whose last member has already exited.
        # Do not hide a real failure to stop a live job-owned process.
        for process in psutil.process_iter():
            try:
                if (
                    os.getpgid(process.pid) == pgid
                    and process.status() != psutil.STATUS_ZOMBIE
                ):
                    raise
            except (ProcessLookupError, psutil.NoSuchProcess):
                continue


def _reap_cloud_group(pgid: int) -> None:
    """Wait for job-owned descendants before workspace cleanup or slot reuse."""
    deadline = time.monotonic() + 10
    while True:
        try:
            while os.waitpid(-pgid, os.WNOHANG)[0]:
                pass
        except ChildProcessError:
            pass
        remaining = False
        for process in psutil.process_iter():
            try:
                if os.getpgid(process.pid) == pgid and (
                    os.getpid() == 1 or process.status() != psutil.STATUS_ZOMBIE
                ):
                    remaining = True
                    break
            except (ProcessLookupError, psutil.NoSuchProcess):
                continue
        if not remaining:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError("Cloud Collection descendants have not exited")
        _kill_cloud_group(pgid)
        time.sleep(0.01)

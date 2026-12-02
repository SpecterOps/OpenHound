"""Run a single collection and hand its result back to the job handler."""

import logging
import multiprocessing
import os
import shutil
import signal
import tempfile
from collections.abc import Callable, Iterator, MutableSequence
from concurrent.futures import Future, ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import nullcontext
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from threading import Thread
from typing import Any, BinaryIO

import dlt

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


@dataclass
class CloudStaging:
    temporary: Path
    # A manager-backed list in the scheduler: publish the saved graph path
    # before conversion, even if the worker never returns its Result.
    saved_graphs: MutableSequence[Path] = field(default_factory=list)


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
    staging: CloudStaging | None = None,
    environment: JobEnvironment | None = None,
    *,
    on_phase: Callable[[str], None] | None = None,
) -> Result:
    """Run the DLT pipeline for the specified collector in a subprocess.

    Loads the collector by name from Python entrypoints. Cloud Collection jobs stage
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
                collector_name, job_id, params, secrets, staging, on_phase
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
            if staging is not None:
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
    staging: CloudStaging | None,
    on_phase: Callable[[str], None] | None = None,
) -> Result:
    configured = params is not None or secrets is not None
    # Retain SDK logging and source-credential isolation; authentication belongs
    # entirely to the extension.
    # TODO: Revisit job-key branching after the platform-wide credential delivery
    #  design is agreed; worker isolation and safe logging remain platform-owned.
    configure = (
        cloud_collection_configuration
        if staging is not None and collector_name == "aws"
        else cloud_job_configuration
    )
    configuration = (
        configure(params or {}, secrets or {}) if configured else nullcontext()
    )
    # Install configuration before importing collectors or constructing pipelines:
    # both can resolve DLT settings. Always remove it, including on worker failure.
    with configuration:
        return _collect_in_worker(collector_name, job_id, staging, on_phase)


def _collect_in_worker(
    collector_name: str,
    job_id: int | str,
    staging: CloudStaging | None,
    on_phase: Callable[[str], None] | None = None,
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
                    mode="write" if staging is not None else "ingest",
                    bhe_url=dlt.config.get("destination.bloodhoundenterprise.url", str),
                )
                if runs_directory
                else None
            )
            output_path = staging.temporary if staging is not None else None
            if saved_run and staging is not None:
                output_path = saved_run.graph
                staging.saved_graphs.append(output_path)
            if saved_run:
                logger.info(
                    "Persisting job %s in saved run %s", job_id, saved_run.directory
                )
            try:
                options: dict[str, Any] = {}
                if output_path is not None or saved_run is not None:
                    options["output_path"] = output_path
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
        self._staging: CloudStaging | None = None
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
                    args=(self._phase_queue, status, collector_name),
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
        report_failure: Callable[[str], object],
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
                report_worker_phase, self._phase_queue, attempt, job_id=str(job_id)
            )
        try:
            if cloud_collection:
                # A killed worker may never return its Result with the output path.
                manager = self._worker_logging.manager
                assert manager is not None
                saved_graphs = manager.list()
                self._staging = CloudStaging(
                    Path(tempfile.mkdtemp(prefix="openhound-job-")), saved_graphs
                )
            self.future = self.executor.submit(
                _subprocess_collect,
                self.collector_name,
                job_id,
                dict(params or {}) if cloud_collection else None,
                dict(secrets or {}) if cloud_collection else None,
                self._staging,
                dict(environment) if cloud_collection and environment else None,
                **options,
            )
        except BrokenProcessPool:
            logger.exception("Failed to submit job %s: process pool is broken.", job_id)
            try:
                self._reset_executor()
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
        return self.future is not None and self.future.done()

    def completed_result(self) -> tuple[Result | None, str | None]:
        """Read the worker result or a safe failure message, retaining it for retries."""
        future = self.future
        assert future is not None
        try:
            result = future.result()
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

    def release(self, result: Result | None = None, *, claim_lost: bool = False) -> None:
        """Discard the finished job and any staged output supplied by its handler."""
        paths = set()
        if self._staging is not None:
            paths.add(self._staging.temporary)
            if claim_lost:
                try:
                    paths.update(self._staging.saved_graphs)
                except Exception:  # noqa: BLE001 - manager proxy may be unavailable
                    logger.warning(
                        "Unable to read saved graph paths for job %s.", self.job_running
                    )
        if result is not None and result.output_path is not None:
            paths.add(result.output_path)
        for path in paths:
            try:
                shutil.rmtree(path)
            except FileNotFoundError:
                pass
            except OSError:
                logger.exception("Unable to remove output for job %s.", self.job_running)
        self._staging = None
        self.future = None
        self.job_running = None

    def abort(self) -> None:
        """Kill and reap the worker, discard its result, and replace the pool."""
        future = self.future
        processes = list((self.executor._processes or {}).values())
        try:
            for process in processes:
                try:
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
            self.release(result, claim_lost=True)
            self.executor = self._create_executor()

    def close(self) -> None:
        try:
            self.executor.shutdown(wait=True, cancel_futures=True)
            if self._staging is not None:
                self.release()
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

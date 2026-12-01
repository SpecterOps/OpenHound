import logging
from types import SimpleNamespace

import pytest

from openhound.core.clients.bloodhound import BloodHoundHTTPError
from openhound.core.models.graph import Graph
from openhound.scheduler import cloud_jobs
from openhound.scheduler import service as scheduler_service
from openhound.scheduler import worker as scheduler_worker
from openhound.scheduler.cloud_jobs import CloudRuntimeUnavailableError
from openhound.scheduler.status import SchedulerStatus
from openhound.scheduler.worker import Result, _subprocess_collect

from .helpers import FakeClock, _support_bundle_operation


@pytest.mark.parametrize("managed", [False, True], ids=["standard", "cloud"])
def test_scheduler_start_routes_requests_by_mode(
    make_service, mock_bloodhound_api, monkeypatch, caplog, managed
):
    service = make_service(managed=managed)
    state = mock_bloodhound_api.app.state
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)

    def next_poll(seconds):
        assert seconds == service.interval
        service.exit = True
        if service.worker.future is not None:
            service.worker.future.set_result(Result({}, service.worker.job_running))

    monkeypatch.setattr(scheduler_service.time, "sleep", next_poll)

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        service.start()

    if managed:
        assert "Cloud Collection service started" in caplog.text
        assert state.client_update_payload is None
        assert state.management_available_requests == 0
        assert len(state.collector_job_queue_requests) == 1
        assert state.jobs_available_requests == state.jobs_current_requests == 0
    else:
        assert "Standard Collection service started" in caplog.text
        assert state.client_update_payload is not None
        assert state.management_available_requests == 1
        assert state.collector_job_queue_requests == []
        assert state.jobs_available_requests == 1


@pytest.mark.parametrize("managed", [False, True], ids=["standard", "cloud"])
def test_poll_still_checks_jobs_when_management_endpoint_fails(
    mock_service, managed_service, mock_bloodhound_api, monkeypatch, caplog, managed
):
    service = managed_service if managed else mock_service

    def fail_management(client):
        raise BloodHoundHTTPError("management unavailable", 503)

    monkeypatch.setattr(
        type(service.client), "management_available", property(fail_management)
    )
    with caplog.at_level(logging.ERROR):
        service._poll()

    state = mock_bloodhound_api.app.state
    if managed:
        assert state.managed_events == ["claim", "retrieve", "start_handoff"]
    else:
        assert state.job_started is True
    assert ("management unavailable" in caplog.text) is (not managed)
    assert any(record.exc_info is not None for record in caplog.records) is (
        not managed
    )


def test_collection_logs_include_extension_and_openhound_versions(monkeypatch, caplog):
    collector = SimpleNamespace(
        name="example",
        package_version="2.3.4",
        metadata=SimpleNamespace(version="1.2.3"),
    )
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )
    monkeypatch.setattr(
        scheduler_worker.dataflow, "pipeline", lambda extension: {"collect": []}
    )
    monkeypatch.setattr(scheduler_worker.openhound, "__version__", "4.5.6")

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        _subprocess_collect("example", 42)

    collection_records = [
        record
        for record in caplog.records
        if record.getMessage().startswith(
            ("Subprocess running collection", "Collection for job")
        )
    ]
    assert len(collection_records) == 2
    for record in collection_records:
        assert record.collector_extension == "example"
        assert record.collector_extension_version == "2.3.4"
        assert record.openhound_version == "4.5.6"
        assert record.job_id == 42


@pytest.mark.parametrize("managed", [False, True], ids=["standard", "cloud"])
def test_scheduler_modes_run_the_same_collection_worker(
    make_service, managed_service, mock_bloodhound_api, monkeypatch, managed
):
    status = SchedulerStatus() if managed else None
    service = make_service(managed=managed, status=status)
    state = mock_bloodhound_api.app.state
    if status is not None:
        service.jobs.secrets_manager = managed_service.jobs.secrets_manager
        status.start()

    collector = SimpleNamespace(
        name="openhound-faker", package_version="test", metadata=None
    )
    monkeypatch.setattr(
        scheduler_worker.CollectorManager,
        "from_entrypoint",
        lambda: SimpleNamespace(collectors=[collector]),
    )

    def pipeline(extension, output_path=None, *, on_phase=None):
        assert extension is collector
        assert (on_phase is not None) is managed
        if on_phase is not None:
            on_phase("collecting")
        graph = Graph(graph={}).model_dump_json()
        if output_path is None:
            service.client.ingest(graph)
        else:
            (output_path / "graph.json").write_text(graph)
        return {"collect": [], "convert": []}

    monkeypatch.setattr(scheduler_worker.dataflow, "pipeline", pipeline)

    clock = FakeClock()
    clock.install(monkeypatch)
    service._poll()
    ((args, kwargs, future),) = service.worker.executor.submitted
    target, *worker_args = args
    assert target is _subprocess_collect
    assert service.worker.future is future
    clock.now = cloud_jobs.HEARTBEAT_INTERVAL
    service._poll()
    monkeypatch.setattr(scheduler_worker.signal, "signal", lambda *args: None)
    result = target(*worker_args, **kwargs)
    assert state.managed_ingest_requests == []
    future.set_result(result)
    if status is not None:
        assert status.snapshot()["jobs"][result.job_id]["state"] == "awaiting_upload"
    service._shutdown()

    assert service.worker.job_running is service.worker.future is None
    if status is not None:
        job_id = state.collector_job_claim_response["id"]
        assert state.collector_job_heartbeat_requests == [(job_id, b"")]
        assert result.job_id == job_id
        assert result.output_path is not None
        assert not result.output_path.exists()
        assert state.managed_ingest_requests == [job_id]
        assert state.collector_job_end_requests == [
            {"job_id": job_id, "body": {"outcome": "succeeded"}}
        ]
        assert state.ingest_requests == 0
        assert not state.job_ended
        assert status.snapshot()["jobs"] == {}
    else:
        assert result.job_id == 123
        assert state.collector_job_heartbeat_requests == []
        assert state.jobs_current_requests == 1
        assert result.output_path is None
        assert state.ingest_requests == 1
        assert state.job_ended
        assert state.collector_job_end_requests == []


def test_cloud_runtime_dependency_fails_before_claim_or_legacy_work(
    managed_service, mock_bloodhound_api
):
    managed_service.jobs.cloud_job_runner = None
    with pytest.raises(
        CloudRuntimeUnavailableError, match="Cloud Collection runtime is required"
    ):
        managed_service.jobs._poll_cloud_jobs()
    state = mock_bloodhound_api.app.state
    assert (
        state.collector_job_claim_requests == state.collector_job_queue_requests == []
    )
    assert state.jobs_available_requests == state.jobs_current_requests == 0
    assert state.job_started is False


def test_mode_config_routes_scheduler_to_cloud_dependency(make_service, monkeypatch):
    monkeypatch.setenv("OPENHOUND__MANAGED", "true")
    service = make_service(managed=None)
    assert isinstance(service.jobs, cloud_jobs.CloudJobs)
    assert service.jobs.cloud_job_runner == service.jobs._run_prepared_cloud_job


def test_cloud_scheduler_skips_legacy_calls_without_collection_runtime(
    managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = managed_service
    state = mock_bloodhound_api.app.state
    service.jobs.cloud_job_runner = None
    state.management_operations = [_support_bundle_operation()]
    polls = []

    def next_poll(seconds):
        assert seconds == service.interval
        polls.append(seconds)
        if len(polls) == 2:
            service.exit = True

    monkeypatch.setattr(scheduler_service.time, "sleep", next_poll)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)
    with caplog.at_level(logging.DEBUG):
        service.start()

    assert len(polls) == 2
    assert state.management_available_requests == 0
    assert state.client_update_payload is None
    assert state.operation_started is False
    assert state.artifact_completed is False
    assert state.operation_end_payload is None
    assert (
        state.collector_job_queue_requests == state.collector_job_claim_requests == []
    )
    assert state.jobs_available_requests == state.jobs_current_requests == 0
    assert state.job_started is False
    assert service.handoffs == []
    assert "Cloud Collection runtime is unavailable; retrying next poll." in caplog.text


@pytest.mark.parametrize("pending", ["claim", "failure"])
def test_cloud_recovery_continues_without_legacy_management(
    managed_service, mock_bloodhound_api, pending
):
    service = managed_service
    jobs = service.jobs
    state = mock_bloodhound_api.app.state
    state.management_operations = [_support_bundle_operation()]
    job_id = state.collector_job_claim_response["id"]
    if pending == "claim":
        jobs._pending_cloud_claim = job_id
    else:
        jobs._pending_cloud_failure = job_id

    service._poll()

    assert state.management_available_requests == 0
    assert state.operation_started is False
    assert state.collector_job_queue_requests == []
    assert jobs._pending_cloud_claim is jobs._pending_cloud_failure is None
    assert state.managed_events == (
        ["claim", "retrieve", "start_handoff"] if pending == "claim" else ["end"]
    )

    service._poll()
    assert state.management_available_requests == 0
    assert state.operation_started is False
    assert len(state.collector_job_queue_requests) == 1


@pytest.mark.parametrize(
    ("job_id", "managed", "message"),
    [
        (123, True, "Cloud Collection job IDs must be strings"),
        ("collector-job-123", False, "Standard Collection job IDs must be integers"),
    ],
    ids=["cloud-rejects-integer", "standard-rejects-string"],
)
def test_job_handler_rejects_invalid_id_type_before_start(
    make_service, mock_bloodhound_api, job_id, managed, message
):
    service = make_service(managed=managed)
    with pytest.raises(TypeError, match=message):
        if managed:
            service.jobs.run_claimed_job(job_id, {}, {})
        else:
            service.jobs._start_job(SimpleNamespace(id=job_id))

    assert mock_bloodhound_api.app.state.collector_job_start_requests == []
    assert mock_bloodhound_api.app.state.job_started is False
    assert service.worker.executor.submitted == []
    assert service.worker.future is service.worker.job_running is None

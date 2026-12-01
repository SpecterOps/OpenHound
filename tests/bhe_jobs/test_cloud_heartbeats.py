import logging
import time
from concurrent.futures import Future, ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timedelta

import pytest
import requests

from openhound.core.clients.bhe_credentials import BHECredentials
from openhound.scheduler import cloud_jobs
from openhound.scheduler import service as scheduler_service
from openhound.scheduler.worker import Result

from .helpers import FakeClock, load_json


def test_cloud_job_uses_shared_poll_loop_without_polling_for_new_jobs(
    mock_managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = mock_managed_service
    future = Future()
    submitted = []

    def submit(*args, **kwargs):
        assert mock_bloodhound_api.app.state.collector_job_start_requests == [
            ("collector-job-123", b"")
        ]
        submitted.append(args)
        return future

    clock = FakeClock()
    monkeypatch.setattr(service.worker.executor, "submit", submit)
    clock.install(monkeypatch)
    monkeypatch.setattr(
        service.jobs,
        "check_cloud_collector_jobs",
        lambda: pytest.fail("job polling must stop during managed collection"),
    )

    def fail_unmanaged_checkin(self):
        pytest.fail("Cloud Collection jobs must use the heartbeat endpoint")

    monkeypatch.setattr(
        service.client.__class__,
        "jobs_current",
        property(fail_unmanaged_checkin),
    )

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        service.jobs.run_claimed_job(
            "collector-job-123", {"node_count": 4}, {"token": "secret-value"}
        )
        assert service.worker.job_running == "collector-job-123"
        for now, expected_heartbeats in (
            (0, 0),
            (299, 0),
            (300, 1),
            (599, 1),
            (600, 2),
        ):
            clock.now = now
            service._poll()
            assert (
                len(mock_bloodhound_api.app.state.collector_job_heartbeat_requests)
                == expected_heartbeats
            )
        future.set_result(Result(results={"collect": []}, job_id="collector-job-123"))
        clock.now = 630
        monkeypatch.setattr(service.jobs, "check_cloud_collector_jobs", lambda: None)
        service._poll()

    assert submitted[0][1:] == (
        "openhound-faker",
        "collector-job-123",
        {"node_count": 4},
        {"token": "secret-value"},
        True,
    )
    assert mock_bloodhound_api.app.state.collector_job_start_requests == [
        ("collector-job-123", b"")
    ]
    assert mock_bloodhound_api.app.state.collector_job_heartbeat_requests == [
        ("collector-job-123", b""),
        ("collector-job-123", b""),
    ]
    assert mock_bloodhound_api.app.state.collector_job_end_requests == [
        {"job_id": "collector-job-123", "body": {"outcome": "succeeded"}}
    ]
    assert service.worker.future is None
    assert service.worker.job_running is None
    assert "claimed successfully" not in caplog.text
    assert "started successfully" in caplog.text
    assert "heartbeat succeeded" in caplog.text
    assert "secret-value" not in caplog.text


def test_cloud_service_renews_a_running_lease_even_with_slow_polling(
    stateful_managed_service, mock_bloodhound_api, monkeypatch
):
    service = stateful_managed_service
    service.interval = 1000  # Longer than both the heartbeat interval and the mock TTL.
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job = state.collector_job_claim_response
    job_id = job["id"]
    sleeps = []

    def finish_on_second_heartbeat_deadline(now):
        sleeps.append(now)
        assert job["status"] == "running"
        assert datetime.fromisoformat(job["claim_expires_at"]) == (
            state.collector_job_clock()
            - timedelta(seconds=cloud_jobs.HEARTBEAT_INTERVAL)
            + state.collector_job_claim_ttl
        )
        if len(sleeps) == 2:
            service.worker.future.set_result(Result({}, job_id))
            service._exit_handler(15, None)

    clock = FakeClock(finish_on_second_heartbeat_deadline)
    clock.mock_bhe_time(state)
    clock.install(monkeypatch)
    monkeypatch.setattr(scheduler_service.signal, "signal", lambda *args: None)

    service.start()

    assert sleeps == [300, 600]
    assert datetime.fromisoformat(job["claim_expires_at"]) == (
        state.collector_job_clock() + state.collector_job_claim_ttl
    )
    assert state.collector_job_heartbeat_requests == [(job_id, b"")] * 2
    assert state.managed_events == [
        "claim",
        "retrieve",
        "heartbeat",
        "heartbeat",
        "end",
    ]
    assert len(state.collector_job_queue_requests) == 1


def test_cloud_heartbeat_refreshes_credentials_once_and_renews_the_lease(
    stateful_managed_service, mock_bloodhound_api, monkeypatch
):
    service = stateful_managed_service
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    state.collector_job_heartbeat_statuses = [401]
    job = state.collector_job_claim_response
    clock = FakeClock()
    clock.mock_bhe_time(state)
    clock.install(monkeypatch)
    refreshes = []

    def refresh():
        refreshes.append(clock.now)
        return BHECredentials(token_id="new-id", token_key="new-key")

    service.client._credential_refresh = refresh
    service._poll()
    future = service.worker.future
    old_expiry = datetime.fromisoformat(job["claim_expires_at"])
    clock.now = 300
    service._poll()

    assert refreshes == [300]
    assert state.collector_job_heartbeat_requests == [(job["id"], b"")] * 2
    assert state.collector_job_heartbeat_authorizations == [
        "bhesignature test-id",
        "bhesignature new-id",
    ]
    assert datetime.fromisoformat(job["claim_expires_at"]) == old_expiry + timedelta(
        seconds=300
    )
    assert service.worker.future is future and not future.done()
    assert service.jobs.next_heartbeat_at == 600


def test_transient_cloud_heartbeat_failures_keep_collection_running(
    mock_managed_service, mock_bloodhound_api, monkeypatch, caplog
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    job_id = "collector-job-123"
    clock = FakeClock()
    clock.install(monkeypatch)
    state.collector_job_heartbeat_statuses = [
        requests.Timeout("raw-provider-secret"),
        503,
    ]

    with caplog.at_level(logging.INFO, logger="openhound.scheduler.service"):
        service.jobs.run_claimed_job(job_id, {}, {})
        future = service.worker.future
        for now, attempts in ((300, 1), (329, 1), (330, 2), (360, 3), (659, 3)):
            clock.now = now
            service._poll()
            assert service.worker.future is future
            assert state.collector_job_heartbeat_requests == [(job_id, b"")] * attempts
        future.set_result(Result(results={}, job_id=job_id))
        service._poll()

    assert state.collector_job_end_requests == [
        {"job_id": job_id, "body": {"outcome": "succeeded"}}
    ]
    assert caplog.text.count("heartbeat request failed") == 2
    assert "heartbeat succeeded" in caplog.text
    assert "raw-provider-secret" not in caplog.text


@pytest.mark.parametrize("during_shutdown", [False, True], ids=["poll", "shutdown"])
def test_cloud_heartbeat_claim_loss_stops_worker_without_reporting_outcome(
    stateful_managed_service,
    mock_bloodhound_api,
    monkeypatch,
    during_shutdown,
):
    service = stateful_managed_service
    service.jobs.cloud_job_runner = service.jobs._run_prepared_cloud_job
    state = mock_bloodhound_api.app.state
    state.collector_job_lost_claim_responses = 0
    job_id = state.collector_job_claim_response["id"]
    future = Future()
    future.set_running_or_notify_cancel()
    events = []
    executor = service.worker.executor

    class Worker:
        pid = None

        def kill(self):
            events.append("kill")
            future.set_exception(BrokenProcessPool("worker killed"))

    executor._processes = {123: Worker()}

    monkeypatch.setattr(executor, "submit", lambda *args, **kwargs: future)

    def shutdown(*, wait, cancel_futures):
        assert wait is True
        assert cancel_futures is True
        events.append("join")

    monkeypatch.setattr(executor, "shutdown", shutdown)
    clock = FakeClock()
    clock.install(monkeypatch)

    service._poll()
    assert state.collector_job_active_id == job_id
    state.collector_job_active_id = None  # BHE cancelled the running claim.
    state.collector_job_queue_response = load_json(
        "collector_jobs_available_empty.json"
    )
    clock.now = 300
    if during_shutdown:
        service._shutdown()
    else:
        service._poll()
        service._poll()

    assert events == ["kill", "join"]
    assert future.cancelled() is False  # A running future cannot simply be cancelled.
    assert service.worker.executor is not executor
    assert service.worker.future is service.worker.job_running is None
    assert service.jobs.next_heartbeat_at is None
    assert state.collector_job_heartbeat_requests == [(job_id, b"")]
    assert state.collector_job_end_requests == []
    assert state.managed_ingest_requests == []


def test_cloud_heartbeat_claim_loss_kills_a_real_running_process(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    executor = ProcessPoolExecutor(max_workers=1, max_tasks_per_child=1)
    original_submit = executor.submit
    service.worker.executor = executor
    monkeypatch.setattr(
        executor, "submit", lambda *args, **kwargs: original_submit(time.sleep, 60)
    )

    mock_bloodhound_api.app.state.collector_job_heartbeat_statuses = [404]
    try:
        service.jobs.run_claimed_job("collector-job-123", {}, {})
        future = service.worker.future
        deadline = time.monotonic() + 10
        while not future.running() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert future.running()
        workers = list(executor._processes.values())
        assert workers and all(worker.is_alive() for worker in workers)

        service.jobs.next_heartbeat_at = 0
        service._poll()

        assert all(not worker.is_alive() for worker in workers)
        assert future.done()
        assert service.worker.future is None
        assert service.worker.executor is not executor
        assert mock_bloodhound_api.app.state.collector_job_end_requests == []
    finally:
        for worker in list((executor._processes or {}).values()):
            worker.kill()
        executor.shutdown(wait=True, cancel_futures=True)
        service.worker.close()


def test_heartbeat_cadence_uses_attempt_start_with_request_latency(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    heartbeat = service.client.heartbeat_collector_job
    starts = []

    def slow_heartbeat(job, **kwargs):
        starts.append(clock.now)
        heartbeat(job, **kwargs)
        clock.now += 7

    monkeypatch.setattr(service.client, "heartbeat_collector_job", slow_heartbeat)
    for now in (300, 600, 900):
        clock.now = now
        service._poll()
        assert service.jobs.next_heartbeat_at == now + 300
        assert service.jobs._heartbeat_delay(1000) == 293
    assert starts == [300, 600, 900]


def test_claim_loss_during_heartbeat_refresh_is_not_treated_as_transient(
    mock_managed_service, mock_bloodhound_api, monkeypatch
):
    service = mock_managed_service
    state = mock_bloodhound_api.app.state
    clock = FakeClock()
    clock.install(monkeypatch)
    service.jobs.run_claimed_job("collector-job-123", {}, {})
    state.collector_job_heartbeat_statuses = [401]

    def claim_lost():
        service.jobs._claim_lost = True
        raise cloud_jobs._CloudClaimLost

    service.client._credential_refresh = claim_lost
    clock.now = 300
    service._poll()
    assert service.worker.job_running is None
    assert state.managed_events == ["heartbeat"]
    assert service.jobs.next_heartbeat_at is None

from types import SimpleNamespace

import pytest

from openhound.scheduler import cloud_jobs


def test_mode_config_routes_scheduler_to_cloud_dependency(make_service, monkeypatch):
    monkeypatch.setenv("OPENHOUND__MANAGED", "true")
    service = make_service(managed=None)
    assert isinstance(service.jobs, cloud_jobs.CloudJobs)
    assert service.jobs.cloud_job_runner == service.jobs._run_prepared_cloud_job


@pytest.mark.parametrize(
    ("job_id", "managed", "message"),
    [
        (123, True, "Cloud Collection job IDs must be strings"),
        ("collector-job-123", False, "Standard Collection job IDs must be integers"),
    ],
    ids=["cloud-rejects-integer", "standard-rejects-string"],
)
def test_job_handler_rejects_invalid_id_type_before_start(
    make_service, job_id, managed, message
):
    service = make_service(managed=managed)
    with pytest.raises(TypeError, match=message):
        if managed:
            service.jobs.run_claimed_job(job_id, {}, {})
        else:
            service.jobs._start_job(SimpleNamespace(id=job_id))

    service.client.start_collector_job.assert_not_called()
    service.client.start_job.assert_not_called()
    service.worker.executor.submit.assert_not_called()
    assert service.worker.future is service.worker.job_running is None

import pytest

from openhound.core.clients import bloodhound_enterprise


@pytest.fixture
def managed_worker_service(managed_service):
    """Use the real runner so a claim is submitted to the test executor."""
    managed_service.jobs.cloud_job_runner = managed_service.jobs._run_prepared_cloud_job
    return managed_service


@pytest.fixture
def stateful_managed_service(managed_service, mock_bloodhound_api):
    state = mock_bloodhound_api.app.state
    state.collector_job_stateful_claims = True
    job_a = state.collector_job_queue_response["data"]["jobs"][0]
    job_b = {**job_a, "id": "22222222-2222-2222-2222-222222222222"}
    state.collector_job_queue_response["data"]["jobs"].append(job_b)
    state.collector_job_lost_claim_responses = (
        bloodhound_enterprise.MANAGED_JOB_CLAIM_MAX_ATTEMPTS
    )
    return managed_service

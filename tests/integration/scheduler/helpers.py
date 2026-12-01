import json
from datetime import UTC, datetime, timedelta

from openhound.scheduler import cloud_jobs
from openhound.scheduler import service as scheduler_service
from tests.bhe_job_data import DATA_ROOT

CLAIMED_PARAMS = {"sources": {"source": {"random": {"node_count": 4}}}}
COLLECTOR_SECRETS = {
    "sources": {
        "source": {"random": {"credentials": {"token": "private-credential-value"}}}
    }
}


def support_bundle_operation() -> dict:
    path = DATA_ROOT / "api" / "management" / "management_available_with_operation.json"
    return json.loads(path.read_text())["data"][0]


class FakeClock:
    def __init__(self, on_sleep=lambda now: None):
        self.now = 0
        self.on_sleep = on_sleep

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        assert seconds > 0
        self.now += seconds
        self.on_sleep(self.now)

    def install(self, monkeypatch):
        monkeypatch.setattr(scheduler_service, "time", self)
        monkeypatch.setattr(cloud_jobs, "time", self)

    def mock_bhe_time(self, state):
        started_at = datetime.now(UTC)
        state.collector_job_clock = lambda: started_at + timedelta(seconds=self.now)

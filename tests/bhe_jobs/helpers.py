import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from openhound.scheduler import cloud_jobs
from openhound.scheduler import service as scheduler_service

DATA_ROOT = Path(__file__).resolve().parents[1] / "test_data"
TEST_DATA_DIR = DATA_ROOT / "api" / "jobs"
MANAGEMENT_DATA_DIR = DATA_ROOT / "api" / "management"
CLAIMED_PARAMS = {"sources": {"source": {"random": {"node_count": 4}}}}
COLLECTOR_SECRETS = {
    "sources": {
        "source": {"random": {"credentials": {"token": "private-credential-value"}}}
    }
}


def load_json(filename: str) -> dict:
    with open(TEST_DATA_DIR / filename, "r") as f:
        return json.load(f)


def _support_bundle_operation() -> dict:
    return json.loads(
        (MANAGEMENT_DATA_DIR / "management_available_with_operation.json").read_text()
    )["data"][0]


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

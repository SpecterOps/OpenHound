import json
from pathlib import Path

DATA_ROOT = Path(__file__).resolve().parent / "test_data"


def load_json(filename: str) -> dict:
    return json.loads((DATA_ROOT / "api" / "jobs" / filename).read_text())

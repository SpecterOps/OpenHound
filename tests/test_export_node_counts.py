import os

os.environ["RUNTIME__LOG_PATH"] = "/tmp/openhound-test-logs"

import csv
import json

import pytest
from typer.testing import CliRunner

from openhound.core.progress import Progress

# A small, distinctive collection, so the export can only match this test's own run
# (not, for example, a sample collection under the user's real ~/.dlt).
EXPECTED_COUNTS = {
    "sample_environment": 1,
    "user": 3,
    "computer": 3,
    "installed_software": 6,
}


@pytest.fixture
def export_sample_node_counts(monkeypatch, tmp_path):
    """Run the sample collector and return a function that exports its node counts."""
    sample_main = pytest.importorskip("openhound_sample.main")

    from openhound.main import app

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    # A non-default dlt data dir: the export must find pipelines where collection put them.
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt-data"))
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__NODE_COUNT", "3")
    monkeypatch.setenv("SOURCES__SOURCE__SAMPLE__SOFTWARE_PER_COMPUTER", "2")

    sample_main.app.collector(
        output_path=tmp_path / "output",
        resources=[],
        progress=Progress.log,
    )

    def run_export(output_format):
        output_directory = tmp_path / "exports"
        result = CliRunner().invoke(
            app,
            [
                "export",
                "node-counts",
                "sample",
                str(output_directory),
                "--format",
                output_format,
            ],
        )
        assert result.exit_code == 0, result.output
        [output_file] = output_directory.glob(f"sample_node_counts_*.{output_format}")
        return output_file

    return run_export


def test_export_node_counts_sample_json(export_sample_node_counts):
    """Export the sample collector's estimated node counts as JSON."""
    output_file = export_sample_node_counts("json")
    rows = json.loads(output_file.read_text())

    assert {row["collector"] for row in rows} == {"sample"}
    assert {
        row["table_name"]: row["estimate_node_count"] for row in rows
    } == EXPECTED_COUNTS


def test_export_node_counts_sample_csv(export_sample_node_counts):
    """Export the sample collector's estimated node counts as CSV."""
    output_file = export_sample_node_counts("csv")
    with output_file.open(newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        rows = list(reader)

    assert reader.fieldnames == [
        "collector",
        "collection_time",
        "table_name",
        "node_name",
        "estimate_node_count",
    ]
    assert {row["collector"] for row in rows} == {"sample"}
    assert {
        row["table_name"]: int(row["estimate_node_count"]) for row in rows
    } == EXPECTED_COUNTS

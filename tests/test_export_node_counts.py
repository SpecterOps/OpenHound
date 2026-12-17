import os

os.environ["RUNTIME__LOG_PATH"] = "/tmp/openhound-test-logs"

import csv
import json

import pytest
from typer.testing import CliRunner

from openhound.core.progress import Progress


@pytest.fixture
def export_sample_node_counts(monkeypatch, tmp_path):
    """Run the sample collector and return a function that exports its node counts."""
    sample_main = pytest.importorskip("openhound_sample.main")

    from openhound.cli import export
    from openhound.main import app

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        export, "DEFAULT_PIPELINE_PATH", tmp_path / ".dlt" / "pipelines"
    )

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

    assert rows
    assert {row["collector"] for row in rows} == {"sample"}
    assert all(row["estimate_node_count"] > 0 for row in rows)
    assert "sample_environment" in {row["table_name"] for row in rows}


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
    assert rows
    assert {row["collector"] for row in rows} == {"sample"}
    assert all(int(row["estimate_node_count"]) > 0 for row in rows)
    assert "sample_environment" in {row["table_name"] for row in rows}

import os

os.environ["RUNTIME__LOG_PATH"] = "/tmp/openhound-test-logs"

import pytest

from openhound.core.progress import Progress


def test_notebook_pipeline_faker(monkeypatch, tmp_path):
    """Run the openhound_faker collector and test that the pipeline notebook is succesfully loaded with a preview/sample data"""
    pytest.importorskip("marimo")
    sample_main = pytest.importorskip("openhound_sample.main")

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)

    sample_main.app.collector(
        output_path=tmp_path / "output",
        resources=[],
        progress=Progress.log,
    )

    # Limit discovery to the sample collector so other installed (never collected) extensions are ignored.
    from openhound.core.manager import CollectorManager

    discover = CollectorManager.from_entrypoint

    def discover_sample(cls, *args, **kwargs):
        manager = discover(*args, **kwargs)
        manager.collectors = [c for c in manager.collectors if c.name == "sample"]
        return manager

    monkeypatch.setattr(
        CollectorManager, "from_entrypoint", classmethod(discover_sample)
    )

    from openhound.notebooks.metrics import app

    _outputs, defs = app.run()

    assert defs["selected_collector"].value == "sample"
    assert defs["selected_extension"].name == "sample"
    assert defs["selected_table"].value == "sample_environment"
    assert defs["sample_df"].height > 0
    assert defs["as_node_df"].height > 0
    assert "prop_displayname" in defs["as_node_df"].columns


@pytest.mark.parametrize(
    ("host", "warns"),
    [("127.0.0.1", False), ("::1", False), ("0.0.0.0", True), ("10.0.0.5", True)],
)
def test_notebook_start_warns_on_non_loopback_host(monkeypatch, host, warns):
    """Warn that the access token is sent unencrypted when binding beyond loopback."""
    pytest.importorskip("starlette")
    import sys
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from typer.testing import CliRunner

    from openhound.cli.notebooks import notebooks_app

    uvicorn = SimpleNamespace(run=MagicMock())
    monkeypatch.setitem(sys.modules, "uvicorn", uvicorn)
    monkeypatch.setitem(
        sys.modules, "marimo", SimpleNamespace(create_asgi_app=MagicMock())
    )

    result = CliRunner().invoke(notebooks_app, ["metrics", "--host", host])

    assert result.exit_code == 0, result.output
    uvicorn.run.assert_called_once()
    assert ("sent unencrypted" in result.output) is warns

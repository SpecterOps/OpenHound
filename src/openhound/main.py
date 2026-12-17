from importlib.util import find_spec
from itertools import chain
from pathlib import Path

import openhound.core.logging  # noqa: F401
from openhound.cli.collect import collect
from openhound.cli.convert import convert
from openhound.cli.create import create_app
from openhound.cli.export import export, register_export_commands
from openhound.cli.override import TyperOverride
from openhound.cli.preproc import preprocess
from openhound.cli.privilege_zone import privilege_zone
from openhound.cli.runs import runs
from openhound.cli.saved_search import saved_searches

BASE_SOUCE_PATH = Path(__file__).parent / "sources"

app = TyperOverride(sources_path=BASE_SOUCE_PATH, pretty_exceptions_enable=True)

# Requires manual registration to register the command for each
# installed extension/addon
register_export_commands(
    chain(app.base_manager.collectors, app.addon_manager.collectors)
)

app.add_typer(collect, name="collect")
app.add_typer(convert, name="convert")
app.add_typer(preprocess, name="preprocess")
app.add_typer(export, name="export")
app.add_typer(create_app, name="create")
app.add_typer(saved_searches, name="searches")
app.add_typer(privilege_zone, name="rules")
app.add_typer(runs, name="runs")
if find_spec("marimo") is not None:
    from openhound.cli.notebooks import notebooks_app

    app.add_typer(notebooks_app, name="notebooks")

if __name__ == "__main__":
    app()

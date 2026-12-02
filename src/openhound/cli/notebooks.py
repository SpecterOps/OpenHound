import secrets
from contextlib import asynccontextmanager
from enum import Enum
from pathlib import Path
from typing import Annotated, Literal, cast

import typer
from pydantic import BaseModel, Field, computed_field
from pydantic.networks import IPvAnyInterface

BASE_PATH = Path(__file__).resolve().parents[1] / "notebooks"


class NotebookOptions(str, Enum):
    METRICS = "metrics"


class NotebookConfig(BaseModel):
    notebook: NotebookOptions
    host: IPvAnyInterface
    port: Annotated[int, Field(ge=1024, le=65535)]
    token: str = Field(
        default_factory=lambda: secrets.token_urlsafe(32),
        repr=False,
        exclude=True,
        min_length=1,
    )

    @property
    def marimo_url(self) -> str:
        return f"http://{str(self.host.ip)}:{self.port}/?access_token={self.token}"

    @property
    def notebook_path(self) -> Path:
        return BASE_PATH / f"{self.notebook.value}.py"


notebooks_app = typer.Typer(help="Start OpenHound Marimo notebooks")


@notebooks_app.command()
def start(
    notebook: Annotated[
        NotebookOptions,
        typer.Argument(help="Notebook to start"),
    ] = NotebookOptions.METRICS,
    host: Annotated[
        str,
        typer.Option("--host", "-h", help="Host for the Marimo server"),
    ] = "127.0.0.1",
    port: Annotated[
        int,
        typer.Option(
            "--port", "-p", min=1024, max=65535, help="Port for the Marimo server"
        ),
    ] = 2718,
):
    """Start one of the bundled OpenHound Marimo notebooks."""
    from rich.console import Console

    try:
        import uvicorn
        from marimo import create_asgi_app
        from starlette.applications import Starlette

    except ModuleNotFoundError as err:
        if err.name != "marimo":
            raise
        Console(stderr=True).print(
            "[red]Error:[/red] Marimo is not installed. Install notebook support with:",
        )
        typer.echo("uv pip install 'openhound[notebooks]'", err=True)
        raise typer.Exit(1) from err
    except ImportError as err:
        Console(stderr=True).print(
            "[red]Error:[/red] Could not load Marimo notebook support. "
            "Reinstall a compatible version with:",
        )
        typer.echo("pip install --upgrade 'openhound[notebooks]'", err=True)
        raise typer.Exit(1) from err

    notebook_config = NotebookConfig.model_validate(
        {"notebook": notebook, "host": host, "port": port}
    )

    server = (
        create_asgi_app(
            token=notebook_config.token,
            include_code=False,
            skew_protection=True,
            session_ttl=120,
        )
        .with_app(path="", root=str(notebook_config.notebook_path))
        .build()
    )

    @asynccontextmanager
    async def notebook_lifespan(app):
        try:
            yield
        finally:
            typer.echo("Shutting down notebook sessions...")
            # Mounted notebook lifespans aren't run by the parent Starlette app.
            for route in app.routes:
                child = getattr(route, "app", None)
                state = getattr(child, "state", None)
                manager = getattr(state, "session_manager", None)
                if manager is not None:
                    await manager.shutdown()

    cast(Starlette, server).router.lifespan_context = notebook_lifespan

    typer.echo(f"Open notebook: {notebook_config.marimo_url}")
    uvicorn.run(server, host=str(notebook_config.host.ip), port=notebook_config.port)

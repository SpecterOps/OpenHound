import csv
import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import entry_points
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal

import dlt
import typer
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.common.schema import Schema
from dlt.destinations import filesystem
from dlt.pipeline.exceptions import CannotRestorePipelineException
from dlt.pipeline.pipeline import Pipeline

from openhound.core.manager import CollectorManager

if TYPE_CHECKING:
    from openhound.core.app import OpenHound
    from openhound.core.asset import BaseAsset, NodeDef

export = typer.Typer(help="Export reports from existing collections")
node_counts = typer.Typer(help="Export estimated node counts")
export.add_typer(node_counts, name="node-counts")

OutputDirectory = Annotated[
    Path,
    typer.Argument(
        file_okay=False,
        dir_okay=True,
        writable=True,
        resolve_path=True,
        help="Output directory for estimated node count exports",
    ),
]


@dataclass(frozen=True)
class CollectorPipeline:
    pipeline: "Pipeline"
    dataset: "dlt.Dataset"
    schema: "Schema"
    tables: list[str]
    table_to_asset: dict[str, type["BaseAsset"] | None]
    node_tables: dict[str, "NodeDef"]

    @classmethod
    def from_pipeline_name(
        cls, collector: "OpenHound", pipeline_name: str
    ) -> "CollectorPipeline":
        # Resolve pipelines_dir like collection does (dlt config, DLT_DATA_DIR, defaults).
        pipeline = dlt.attach(pipeline_name)
        dlt_schema = pipeline.schemas[collector.name]

        trace = pipeline.last_trace
        load_info = trace.last_load_info if trace else None
        if load_info is None:
            raise ValueError(
                f"Pipeline '{pipeline.pipeline_name}' has no recorded load destination"
            )

        dlt_dataset = dlt.dataset(
            destination=filesystem(
                bucket_url=load_info.destination_displayable_credentials,
            ),
            dataset_name=pipeline.dataset_name,
            schema=dlt_schema,
        )
        tables = [
            table
            for table in dlt_schema.data_table_names(seen_data_only=True)
            if not table.startswith("_")
        ]

        resource_assets = {}
        table_assets = {}
        for resource in collector.dlt_resources:
            asset = getattr(resource.validator, "model", None)
            if asset not in collector.asset_nodes:
                continue

            resource_assets[resource.name] = asset
            if isinstance(resource.table_name, str):
                table = dlt_schema.naming.normalize_table_identifier(
                    resource.table_name
                )
                table_assets[table] = asset

        table_to_asset = {
            table: resource_assets.get(
                details.get("resource") or "", table_assets.get(table)
            )
            for table, details in dlt_schema.tables.items()
        }
        node_tables = {}
        for table in tables:
            asset = table_to_asset.get(table)
            node = collector.asset_nodes.get(asset) if asset is not None else None
            if node is not None:
                node_tables[table] = node

        return cls(
            pipeline=pipeline,
            dataset=dlt_dataset,
            schema=dlt_schema,
            tables=tables,
            table_to_asset=table_to_asset,
            node_tables=node_tables,
        )

    def node_counts(self) -> dict[str, int]:
        """Estimated node count per node-producing table: one node per stored row."""
        if not self.node_tables:
            return {}

        return dict(
            self.dataset.row_counts(table_names=list(self.node_tables)).fetchall()
        )


def _register_collector(collector: "OpenHound") -> None:
    @node_counts.command(
        name=collector.name,
        help=f"Export estimated node counts for {collector.name}",
    )
    def export_node_counts(
        output_directory: OutputDirectory,
        output_format: Annotated[
            Literal["json", "csv"],
            typer.Option("--format", help="Output format"),
        ] = "csv",
        pipeline: Annotated[
            str,
            typer.Option("--pipeline", help="Existing DLT collection pipeline name"),
        ] = f"{collector.name}_collect",
    ) -> None:

        # We'll have to load the extension to discover the resources properly
        extension = next(
            (
                entry
                for entry in entry_points(group="openhound.sources")
                if entry.load() is collector
            ),
            None,
        )
        if extension is None:
            # A collector loaded from the filesystem (deprecated) instead of
            # an installed extension.
            typer.echo(
                f"Error: Collector '{collector.name}' is not registered through an "
                "'openhound.sources' entry point. Node count export requires an "
                "installed extension. No export was written.",
                err=True,
            )
            raise typer.Exit(code=1)

        CollectorManager._load_extension_source(extension)

        try:
            collector_pipeline = CollectorPipeline.from_pipeline_name(
                collector=collector, pipeline_name=pipeline
            )
        except CannotRestorePipelineException:
            # No local pipeline state: the collector was never run here.
            typer.echo(
                f"Error: No collection found for '{collector.name}' (pipeline "
                f"'{pipeline}'). Run the collector first. No export was written.",
                err=True,
            )
            raise typer.Exit(code=1) from None

        except ValueError as error:
            typer.echo(
                f"Error: {error}. The latest run of '{pipeline}' did not reach the "
                "load step (for example, extraction failed), so the collected data "
                "cannot be located. Run a successful collection and try again. "
                "No export was written.",
                err=True,
            )
            raise typer.Exit(code=1) from None

        try:
            counts = collector_pipeline.node_counts()
        except DestinationUndefinedEntity as error:
            typer.echo(
                f"Warning: No data was found for table '{error}'. No export was written.",
                err=True,
            )
            raise typer.Exit(code=1) from None

        collection_time = collector_pipeline.pipeline.last_trace.started_at.isoformat()
        rows = [
            {
                "collector": collector.name,
                "collection_time": collection_time,
                "table_name": table,
                "node_name": node.kind,
                "estimate_node_count": counts[table],
            }
            for table, node in collector_pipeline.node_tables.items()
        ]

        output_directory.mkdir(parents=True, exist_ok=True)
        export_time = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        output_file = output_directory / (
            f"{collector.name}_node_counts_{export_time}.{output_format}"
        )

        with output_file.open("x", newline="", encoding="utf-8") as file:
            if output_format == "json":
                json.dump(rows, file, indent=2)
                file.write("\n")
            else:
                writer = csv.DictWriter(
                    file,
                    fieldnames=[
                        "collector",
                        "collection_time",
                        "table_name",
                        "node_name",
                        "estimate_node_count",
                    ],
                )
                writer.writeheader()
                writer.writerows(rows)

        typer.echo(f"Exported estimated node counts to {output_file}")


def register_export_commands(collectors: Iterable["OpenHound"]) -> None:
    """Expose the shared export command once per discovered collector name."""
    by_name = {collector.name: collector for collector in collectors}
    for collector in by_name.values():
        _register_collector(collector)

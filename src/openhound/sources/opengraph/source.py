from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from pathlib import Path

import dlt
from dlt.common.json import json
from dlt.common.libs.pyarrow import is_arrow_item
from dlt.common.libs.pydantic import pydantic_to_table_schema_columns

from openhound.core.asset import BaseAsset
from openhound.core.lookup import LookupManager
from openhound.core.storage import FileFormat, TableFormat
from openhound.sources.resource_files.source import ReaderSettings, resource_files

from .entries import GraphContent

# DLT page boundary; partial pages flush per input file.
READ_PAGE_SIZE = 1000


@dataclass
class GraphResource:
    table: str
    model: type[BaseAsset]


def _generate_graph_content(
    resources: Iterable[dict],
    model: type[BaseAsset],
    batch_size: int,
    apply_context: Callable | None = None,
    source_kind: str | None = None,
):
    """Convert one DLT page into bounded OpenGraph batches."""
    edge_parts = []
    json_fields = {
        name
        for name, column in pydantic_to_table_schema_columns(model).items()
        if column["data_type"] == "json"
    }

    def serialize(content):
        if hasattr(content, "model_dump"):
            return content.model_dump()
        return asdict(content)

    for resource in resources:
        resource = {
            name: json.loads(value)
            if name in json_fields and isinstance(value, str)
            else value
            for name, value in resource.items()
        }
        parsed_resource = model(**resource)
        if apply_context:
            apply_context(parsed_resource)

        as_node = parsed_resource.as_node
        if as_node:
            if source_kind is not None and source_kind not in as_node.kinds:
                as_node.kinds.append(source_kind)
            yield {
                "graph": {
                    "content": serialize(as_node),
                    "entity_type": "node",
                },
            }

        for edge in parsed_resource.edges or []:
            edge_parts.append(serialize(edge))
            if len(edge_parts) == batch_size:
                yield {"graph": {"content": edge_parts, "entity_type": "edge"}}
                edge_parts = []

    if edge_parts:
        yield {"graph": {"content": edge_parts, "entity_type": "edge"}}


@dlt.source(name="opengraph", max_table_nesting=0)
def opengraph(
    graph_resources: list[GraphResource],
    bucket_url: str,
    lookup: LookupManager,
    extras: dict | None = None,
    batch_size: int = 150,
    source_kind: str | None = None,
    file_type: FileFormat | None = None,
    glob: str | None = None,
    chunksize: int = READ_PAGE_SIZE,
    table_format: TableFormat | None = None,
):
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    reader_settings = ReaderSettings(
        file_type=file_type, glob=glob, chunksize=chunksize, table_format=table_format
    )
    if not graph_resources:
        return

    readers = resource_files(
        root=Path(bucket_url),
        resources={
            f"{resource.model.__name__.lower()}_input": resource.table
            for resource in graph_resources
        },
        **reader_settings.model_dump(),
    )

    def apply_context(obj):
        obj._lookup = lookup
        obj._extras = extras

    for graph_resource in graph_resources:
        table_name = f"{graph_resource.model.__name__.lower()}_fs"
        reader = readers.resources[f"{graph_resource.model.__name__.lower()}_input"]

        @dlt.transformer(parallelized=False, name=table_name, columns=GraphContent)
        def generate_graph(resources, model, apply_context: Callable | None = None):
            if is_arrow_item(resources):
                resources = resources.to_pylist()
            yield from _generate_graph_content(
                resources, model, batch_size, apply_context, source_kind=source_kind
            )

        yield reader | generate_graph(
            model=graph_resource.model, apply_context=apply_context
        )

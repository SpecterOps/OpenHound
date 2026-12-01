from collections.abc import Generator
from pathlib import Path

import dlt
from dlt.common.json import json
from dlt.common.libs.pyarrow import is_arrow_item
from dlt.extract import DltResource
from dlt.sources.filesystem import filesystem, read_jsonl, read_parquet

from openhound.core.configuration import FileFormat, ReaderSettings, TableFormat

FILE_FORMAT_LOADERS: dict[FileFormat, DltResource] = {
    FileFormat.JSONL: read_jsonl,
    FileFormat.PARQUET: read_parquet,
}


def _decode_json_columns(items, columns: list[str]):
    """Restore only schema-declared JSON columns, leaving text columns intact."""
    if is_arrow_item(items):
        items = items.to_pylist()
    single_row = isinstance(items, dict)
    rows = [items] if single_row else items
    decoded = [
        {
            key: json.loads(value)
            if key in columns and isinstance(value, str)
            else value
            for key, value in row.items()
        }
        for row in rows
    ]
    return decoded[0] if single_row else decoded


@dlt.source(name="resource_files", max_table_nesting=0)
def resource_files(
    root: Path,
    resources: dict[str, str],
    glob: str | None = None,
    file_format: FileFormat | None = None,
    table_format: TableFormat | None = None,
    chunksize: int = 1000,
) -> Generator[DltResource]:
    settings = ReaderSettings(
        file_format=file_format,
        table_format=table_format,
        chunksize=chunksize,
        glob=glob,
    )

    # Filesystem destination schemas retain the logical JSON types that Parquet
    # stores as strings. Use those types rather than guessing from string values.
    dataset = None
    if settings.file_format == FileFormat.PARQUET or settings.use_dataset:
        dataset = dlt.dataset(
            destination=dlt.destinations.filesystem(bucket_url=str(root.parent)),
            dataset_name=root.name,
        )

    def restore_json(reader, table_name):
        columns = dataset.schema.tables.get(table_name, {}).get("columns", {})
        json_columns = [
            name for name, column in columns.items() if column["data_type"] == "json"
        ]
        reader.apply_hints(columns=columns)
        if not json_columns:
            return reader
        return reader.add_map(lambda items: _decode_json_columns(items, json_columns))

    if not settings.use_dataset:
        for resource, path in resources.items():
            resource_path = Path(root) / path
            reader = filesystem(
                bucket_url=str(resource_path),
                file_glob=settings.effective_glob,
            )
            loader = FILE_FORMAT_LOADERS[settings.file_format or FileFormat.JSONL](
                chunksize=settings.chunksize
            )
            result = (reader | loader).with_name(resource)
            if dataset is not None:
                result = restore_json(result, path)
            yield result

    else:
        for resource_name, table_name in resources.items():
            yield restore_json(
                dlt.resource(
                    dataset[table_name].iter_arrow(chunk_size=settings.chunksize),
                    name=resource_name,
                ),
                table_name,
            )

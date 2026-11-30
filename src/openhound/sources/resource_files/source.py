from collections.abc import Generator
from pathlib import Path

import dlt
from dlt.extract import DltResource
from dlt.sources.filesystem import filesystem, read_jsonl, read_parquet

from openhound.core.configuration import FileFormat, ReaderSettings, TableFormat

FILE_FORMAT_LOADERS: dict[FileFormat, DltResource] = {
    FileFormat.JSONL: read_jsonl,
    FileFormat.PARQUET: read_parquet,
}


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
            yield (reader | loader).with_name(resource)

    else:
        dataset = dlt.dataset(
            destination=dlt.destinations.filesystem(
                bucket_url=str(root.parent),
            ),
            dataset_name=root.name,
        )

        for resource_name, table_name in resources.items():
            yield dlt.resource(
                dataset[table_name].iter_arrow(chunk_size=settings.chunksize),
                name=resource_name,
                columns=dataset.schema.tables[table_name]["columns"],
            )

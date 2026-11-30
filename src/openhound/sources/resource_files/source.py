from pathlib import Path
from typing import Generator, Self

import dlt
from dlt.extract import DltResource
from dlt.sources.filesystem import filesystem, read_jsonl, read_parquet
from pydantic import BaseModel, ConfigDict, Field, model_validator

from openhound.core.storage import FileFormat, TableFormat

FILETYPE_LOADERS: dict[FileFormat, DltResource] = {
    FileFormat.JSONL: read_jsonl,
    FileFormat.PARQUET: read_parquet,
}


class ReaderSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    file_type: FileFormat | None = None
    table_format: TableFormat | None = None
    glob: str | None = Field(default=None, min_length=1)
    chunksize: int = Field(default=1000, gt=0)

    @model_validator(mode="after")
    def validate_reader_options(self) -> Self:
        if self.file_type is not None and self.glob is None:
            raise ValueError("glob must be specified when file_type is specified")
        if self.table_format is not None and not self.use_dataset:
            raise ValueError("Manual file options cannot be applied to table snapshots")
        return self

    @property
    def use_dataset(self) -> bool:
        return self.file_type is None and self.glob is None


@dlt.source(name="resource_files", max_table_nesting=0)
def resource_files(
    root: Path,
    resources: dict[str, str],
    glob: str | None = None,
    file_type: FileFormat | None = None,
    table_format: TableFormat | None = None,
    chunksize: int = 1000,
) -> Generator[DltResource, None, None]:
    settings = ReaderSettings(
        file_type=file_type, table_format=table_format, chunksize=chunksize, glob=glob
    )

    if not settings.use_dataset:
        for resource, path in resources.items():
            resource_path = Path(root) / path
            reader = filesystem(bucket_url=str(resource_path), file_glob=settings.glob)
            loader = FILETYPE_LOADERS[settings.file_type or FileFormat.JSONL](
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

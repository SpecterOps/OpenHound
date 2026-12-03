from enum import Enum
from typing import Any, ClassVar, Self

from dlt.common.configuration import configspec
from dlt.common.configuration.resolve import resolve_configuration
from dlt.common.configuration.specs import BaseConfiguration
from pydantic import BaseModel, ConfigDict, Field, model_validator


class WriteDisposition(str, Enum):
    REPLACE = "replace"
    APPEND = "append"
    MERGE = "merge"
    UPSERT = "upsert"


class FileFormat(str, Enum):
    JSONL = "jsonl"
    PARQUET = "parquet"


class TableFormat(str, Enum):
    DELTA = "delta"
    ICEBERG = "iceberg"


@configspec
class OpenHoundConfiguration(BaseConfiguration):
    """Common reading/writing defaults from the [openhound] configuration section."""

    __section__: ClassVar[str] = "openhound"

    file_format: str = "jsonl"
    table_format: str | None = None
    glob: str | None = None
    chunksize: int = 1000


class FileSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    file_format: FileFormat | None = None
    table_format: TableFormat | None = None
    glob: str | None = Field(default=None, min_length=1)

    @classmethod
    def from_configuration(cls, **overrides: Any) -> Self:
        # None means inherit configuration, matching omitted CLI arguments.
        settings = resolve_configuration(
            OpenHoundConfiguration(),
            explicit_value={
                name: value for name, value in overrides.items() if value is not None
            },
        )
        # Pydantic ignores settings not declared on cls (e.g. reader chunksize
        # when constructing FileSettings), while subclasses validate their fields.
        return cls.model_validate(dict(settings))


class WriterSettings(FileSettings):
    file_format: FileFormat = FileFormat.JSONL

    @model_validator(mode="after")
    def validate_table_format(self) -> Self:
        if self.table_format is not None and self.file_format != FileFormat.PARQUET:
            raise ValueError(
                f"Table format '{self.table_format.value}' requires file format 'parquet'"
            )
        return self


class ReaderSettings(FileSettings):
    chunksize: int = Field(default=1000, gt=0)

    @model_validator(mode="after")
    def validate_reader_options(self) -> Self:
        if self.table_format is not None and self.glob is not None:
            raise ValueError("A glob cannot be applied to table snapshots")
        return self

    @property
    def use_dataset(self) -> bool:
        return self.table_format is not None

    @property
    def effective_glob(self) -> str:
        if self.glob is not None:
            return self.glob
        return {
            FileFormat.JSONL: "**/*.jsonl.gz",
            FileFormat.PARQUET: "**/*.parquet",
        }[self.file_format or FileFormat.JSONL]

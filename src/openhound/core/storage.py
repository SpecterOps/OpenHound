from enum import Enum
from typing import Self

from pydantic import BaseModel, ConfigDict, model_validator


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


class StorageSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    file_format: FileFormat = FileFormat.JSONL
    table_format: TableFormat | None = None

    @model_validator(mode="after")
    def validate_table_format(self) -> Self:
        if self.table_format is not None and self.file_format != FileFormat.PARQUET:
            raise ValueError(
                f"Table format '{self.table_format.value}' requires file format 'parquet'"
            )
        return self

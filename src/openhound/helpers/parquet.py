from dlt.common.data_writers.writers import ParquetDataWriter
from dlt.common.schema.typing import TTableSchemaColumns


class NestedParquetWriter(ParquetDataWriter):
    """Preserve explicitly hinted nested Python values in Parquet.

    Mirrors the fix proposed in dlt-hub/dlt#4299. DLT already reconstructs the
    Arrow schema from x-nested-type, but its object writer still JSON-encodes
    those values. This subclass only corrects that serialization decision.
    Importing it does not replace or register any DLT writer.
    """

    def write_header(self, columns_schema: TTableSchemaColumns) -> None:
        super().write_header(columns_schema)
        # DLT's write_data JSON-encodes nested_indices. Keep native values only
        # when schema construction also honored their nested-type hints.
        if self._caps.supports_nested_types:
            self.nested_indices = [
                name
                for name in self.nested_indices
                if not columns_schema[name].get("x-nested-type")
            ]

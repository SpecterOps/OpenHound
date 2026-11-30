import dlt.normalize.normalize as normalize_module
from dlt.common.data_writers.writers import WRITER_SPECS, ParquetDataWriter
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.normalize.worker import TWorkerRV, w_normalize_files


class NestedParquetWriter(ParquetDataWriter):
    """Preserve explicitly hinted nested Python values in Parquet.

    Mirrors the fix proposed in dlt-hub/dlt#4299. DLT already reconstructs the
    Arrow schema from x-nested-type, but its object writer still JSON-encodes
    those values. This subclass only corrects that serialization decision.
    Registered process-wide during OpenHound initialization.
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


def _normalize_nested_files(*args, **kwargs) -> TWorkerRV:
    # Spawned normalization workers do not inherit the parent's registry. This
    # importable entry point installs the same writer for each worker task.
    register_nested_parquet_writer()
    return w_normalize_files(*args, **kwargs)


def register_nested_parquet_writer() -> None:
    """Enable native nested Parquet columns throughout this OpenHound process.

    Repeated registration is harmless. Only Python-object Parquet output is
    replaced; JSONL and Arrow writers keep their original registrations.
    """
    WRITER_SPECS[ParquetDataWriter.writer_spec()] = NestedParquetWriter
    normalize_module.w_normalize_files = _normalize_nested_files

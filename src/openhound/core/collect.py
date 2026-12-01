import logging
from dataclasses import dataclass
from pathlib import Path

import dlt
from dlt.common.pipeline import LoadInfo
from dlt.destinations import filesystem
from dlt.extract.source import DltSource
from dlt.extract.validation import PydanticValidator
from dlt.pipeline.pipeline import Pipeline

from openhound.core.configuration import (
    FileFormat,
    TableFormat,
    WriteDisposition,
    WriterSettings,
)
from openhound.core.logging import logger_override
from openhound.core.pipeline import BasePipeline
from openhound.core.progress import Progress
from openhound.helpers.pydantic import pydantic_to_nested_columns

logger = logging.getLogger(__name__)

DEFAULT_SCHEMA_CONTRACT = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "discard_row",
}


class Collector(BasePipeline):
    """Collect using resource dispositions unless explicitly overridden globally.

    OpenHound resource/transformer decorators default to ``replace`` for full-state
    snapshots. Resources created directly with DLT retain DLT's own defaults.
    """

    def __init__(
        self,
        name: str,
        output_path: Path,
        resources: list[str] | None = None,
        progress: Progress = Progress.tqdm,
        schema_contract: dict | None = None,
        file_format: FileFormat | str | None = None,
        table_format: TableFormat | str | None = None,
        write_disposition: WriteDisposition | None = None,
    ):
        self.storage = WriterSettings.from_configuration(
            file_format=file_format, table_format=table_format
        )

        self.name = name
        self.output_path = output_path
        self.resources = resources if resources else []
        self.progress = progress
        self.write_disposition = write_disposition
        self.schema_contract = (
            schema_contract if schema_contract is not None else DEFAULT_SCHEMA_CONTRACT
        )

    @property
    def pipeline(self) -> Pipeline:
        fs_dest = filesystem(
            bucket_url=str(self.output_path),
        )
        pipeline = dlt.pipeline(
            pipeline_name=f"{self.name}_collect",
            destination=fs_dest,
            dataset_name=self.name,
            progress=self.progress.value,
        )

        return pipeline

    def run(self, source_object: DltSource, **kwargs) -> LoadInfo:
        """Run the DLT pipeline to start collecting resource.

        Args:
            source_object (DltSource): The DLT source returning the DLT resources/transformers
        """
        logger.info(f"Starting collector '{self.name}'")
        self.output_path.mkdir(parents=True, exist_ok=True)
        all_resources = source_object
        if self.resources:
            all_resources = all_resources.with_resources(*self.resources)

        native_parquet = self.storage.file_format == FileFormat.PARQUET
        if native_parquet:
            # Hints are write metadata, not pipe transformations. Clone so a
            # subsequent JSONL run of the same source keeps its original hints.
            all_resources = all_resources.clone()
            caps = filesystem(bucket_url=str(self.output_path)).capabilities()
            for resource in all_resources.resources.selected.values():
                validator = resource.validator
                # DLT's source clone shares resource hint dictionaries. Applying
                # no new hints detaches them without replacing the validator.
                if isinstance(validator, PydanticValidator):
                    resource.apply_hints()
                columns = resource.columns
                if isinstance(validator, PydanticValidator) and isinstance(
                    columns, dict
                ):
                    nested_columns = pydantic_to_nested_columns(
                        validator.original_model, caps
                    )
                    for name, column in nested_columns.items():
                        if (
                            "x-nested-type" in column
                            and columns[name]["data_type"] == "json"
                        ):
                            # apply_hints(columns=...) would replace the Pydantic
                            # validator. DLT explicitly allows in-place column edits.
                            columns[name]["x-nested-type"] = column["x-nested-type"]  # type: ignore[typeddict-unknown-key, typeddict-item]

        logger_override.set_handler(self.name)
        return self._run(
            all_resources,
            write_disposition=self.write_disposition,
            loader_file_format=self.storage.file_format.value,
            table_format=(
                self.storage.table_format.value if self.storage.table_format else None
            ),
            schema_contract=self.schema_contract,
        )


@dataclass
class CollectContext:
    pipeline: Collector

from types import UnionType
from typing import Annotated, Any, Literal, Union, get_args, get_origin

import pyarrow as pa
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.libs.pyarrow import (
    columns_to_arrow,
    get_nested_column_type_from_py_arrow,
    get_py_arrow_datatype,
)
from dlt.common.libs.pydantic import pydantic_to_table_schema_columns
from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns
from pydantic import BaseModel, create_model


def pydantic_to_nested_columns(
    model: type[BaseModel],
    caps: DestinationCapabilitiesContext,
) -> TTableSchemaColumns:
    """Enrich DLT's Pydantic columns with native Arrow nested-type hints.

    Supports nested models, typed lists, and optional fields recursively. Scalar
    mappings and column names are delegated to DLT. Fixed-shape objects must use
    models, not dictionaries. Ambiguous unions, Any, and recursive models raise
    field-specific TypeErrors. Serialization behavior is left to DLT. Root models
    and DLT's explicit nested-type skipping retain their original column hints.

    This only generates hints, it neither enables native writing nor changes
    resource validation.
    """
    return _model_columns(model, caps, (), model.__name__)


def _unwrap(annotation: Any, path: str) -> tuple[Any, bool]:
    # Like DLT's annotation helpers, unwrap Annotated and Optional before type
    # mapping. Track nullability separately for Arrow fields and list elements.
    nullable = False
    while True:
        origin = get_origin(annotation)
        if origin is Annotated:
            annotation = get_args(annotation)[0]
        elif origin in (Union, UnionType):
            args = get_args(annotation)
            types = [arg for arg in args if arg is not type(None)]
            # DLT currently picks a union's first type. A native Arrow field needs
            # one concrete type, so only the optional (T | None) case is supported.
            if len(types) != 1:
                raise TypeError(f"{path}: heterogeneous unions are unsupported")
            nullable |= len(types) != len(args)
            annotation = types[0]
        else:
            return annotation, nullable


def _model_columns(
    model: type[BaseModel],
    caps: DestinationCapabilitiesContext,
    parents: tuple[type[BaseModel], ...],
    path: str,
) -> TTableSchemaColumns:
    # JSON can represent recursive models, but a fixed Arrow schema cannot.
    if model in parents:
        raise TypeError(f"{path}: recursive models cannot define a finite Arrow schema")
    # Keep DLT authoritative for scalar mappings, aliases, and column nullability.
    # Its adapter maps nested models/lists to generic json, losing their structure.
    columns = pydantic_to_table_schema_columns(model)
    config = getattr(model, "dlt_config", {}) or {}
    if model.__pydantic_root_model__ or config.get(
        "skip_complex_types", config.get("skip_nested_types", False)
    ):
        # Do not reinterpret DLT's special root-model handling or its explicit
        # flatten/skip behavior. The deprecated setting takes precedence in DLT.
        return columns

    for field_name, field in model.model_fields.items():
        field_path = f"{path}.{field_name}"
        # Match the column lookup used by DLT's Pydantic adapter, rather than
        # introducing different serialization/alias rules here.
        name = field.alias or field_name
        column = columns.get(name)
        dtype, _ = _arrow_type(
            field.annotation, caps, (*parents, model), field_path, column
        )
        if column is None:
            raise TypeError(f"{field_path}: DLT did not generate column hints")
        if pa.types.is_nested(dtype):
            # DLT represents native nesting as json + x-nested-type. Let its
            # helper serialize the Arrow type; leave all other column hints intact.
            column.update(get_nested_column_type_from_py_arrow(dtype))

    return columns


def _arrow_type(
    annotation: Any,
    caps: DestinationCapabilitiesContext,
    parents: tuple[type[BaseModel], ...],
    path: str,
    column: TColumnSchema | None = None,
) -> tuple[pa.DataType, bool]:
    annotation, nullable = _unwrap(annotation, path)
    if annotation is Any or annotation is object:
        raise TypeError(f"{path}: Any/object is unsupported; specify a concrete type")

    origin = get_origin(annotation)
    if origin is list:
        # Unlike DLT's generic json mapping, retain the list's element type and
        # distinguish a nullable list from nullable elements within that list.
        args = get_args(annotation)
        if len(args) != 1:
            raise TypeError(f"{path}: lists require a concrete item type")
        (item_type,) = args
        dtype, item_nullable = _arrow_type(item_type, caps, parents, f"{path}[]")
        return pa.list_(pa.field("item", dtype, nullable=item_nullable)), nullable
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        # Enrich the child model first, then let DLT reconstruct its Arrow fields
        # (including scalar destination capabilities) before embedding the struct.
        columns = _model_columns(annotation, caps, parents, path)
        return pa.struct(list(columns_to_arrow(columns, caps, "UTC"))), nullable
    if origin is Literal:
        if len({type(value) for value in get_args(annotation)}) != 1:
            raise TypeError(f"{path}: heterogeneous literals are unsupported")
    elif origin is not None or annotation in (list, dict, tuple, set):
        raise TypeError(
            f"{path}: unsupported collection/type {annotation!r}; "
            "use typed lists and nested Pydantic models"
        )

    if column is None:
        # List elements have no standalone DLT column. Let the same Pydantic
        # adapter infer their scalar hints instead of maintaining a second map.
        scalar = create_model("_Scalar", value=(annotation, ...))
        column = pydantic_to_table_schema_columns(scalar).get("value")
    if column is None or column["data_type"] == "json":
        raise TypeError(f"{path}: no supported scalar mapping for {annotation!r}")
    # Use the same scalar conversion as DLT's Parquet schema builder, including
    # destination-specific timestamp precision and decimal defaults.
    return get_py_arrow_datatype(column, caps, tz="UTC"), nullable

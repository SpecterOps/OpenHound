from importlib.metadata import PackageNotFoundError, version

from openhound.helpers.parquet import register_nested_parquet_writer

try:
    __version__ = version("openhound")
except PackageNotFoundError:
    __version__ = "unknown"

register_nested_parquet_writer()

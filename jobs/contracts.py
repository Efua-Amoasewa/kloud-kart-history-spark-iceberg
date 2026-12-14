"""
contracts.py -- stop loudly when a raw export does not match its schema.

Spark reads Parquet with the schema it is given: a renamed column comes back
as all nulls and a re-typed column can be cast without complaint, so a
changed export could flow through and quietly change Nana's numbers. Before
any stage reads a file, this module opens the file's footer (a few kilobytes,
not the data) and compares its columns and types with the expected schema in
schemas.py. Any difference stops the run with the file name and the exact
difference, which is what the "changed column" incident drill tests.
"""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampNTZType,
    TimestampType,
)


class SchemaContractError(RuntimeError):
    """A raw export does not match the schema the pipeline was built for."""


def spark_to_arrow(spark_type):
    """The Arrow type a Parquet footer shows for a given Spark field type."""
    if isinstance(spark_type, StringType):
        return pa.string()
    if isinstance(spark_type, LongType):
        return pa.int64()
    if isinstance(spark_type, IntegerType):
        return pa.int32()
    if isinstance(spark_type, DoubleType):
        return pa.float64()
    if isinstance(spark_type, DecimalType):
        return pa.decimal128(spark_type.precision, spark_type.scale)
    if isinstance(spark_type, TimestampNTZType):
        return pa.timestamp("us")
    if isinstance(spark_type, TimestampType):
        return pa.timestamp("us", tz="UTC")
    if isinstance(spark_type, DateType):
        return pa.date32()
    raise SchemaContractError(f"no Arrow mapping for Spark type {spark_type}")


def expected_arrow_types(spark_schema):
    """Column name -> expected Arrow type, from a Spark StructType."""
    return {field.name: spark_to_arrow(field.dataType) for field in spark_schema.fields}


def describe_differences(file_schema, expected):
    """Human-readable list of every way a file's schema differs from expected."""
    found = {field.name: field.type for field in file_schema}
    problems = []
    for name, expected_type in expected.items():
        if name not in found:
            problems.append(f"missing column '{name}' (expected {expected_type})")
        elif found[name] != expected_type:
            problems.append(f"column '{name}' is {found[name]}, expected {expected_type}")
    for name in found:
        if name not in expected:
            problems.append(f"unexpected column '{name}' ({found[name]})")
    return problems


def check_parquet_files(files, spark_schema, source_name):
    """
    Check every file's footer against spark_schema.

    Returns the number of files checked. Raises SchemaContractError listing
    every non-matching file, so one run reports all problems at once.
    """
    expected = expected_arrow_types(spark_schema)
    failures = []
    for file_path in files:
        file_schema = pq.read_schema(file_path)
        problems = describe_differences(file_schema, expected)
        if problems:
            failures.append(f"{file_path}: " + "; ".join(problems))
    if failures:
        shown = "\n  ".join(failures[:20])
        more = f"\n  ... and {len(failures) - 20} more" if len(failures) > 20 else ""
        raise SchemaContractError(
            f"{len(failures)} {source_name} file(s) do not match the expected schema. "
            f"Nothing was written. Fix the export or update schemas.py on purpose:\n  "
            f"{shown}{more}")
    return len(files)


def check_csv_header(file_path, spark_schema, source_name):
    """Check a CSV file's header row names the expected columns, in order."""
    with open(file_path, encoding="utf-8") as handle:
        header = handle.readline().strip().split(",")
    expected = [field.name for field in spark_schema.fields]
    if header != expected:
        raise SchemaContractError(
            f"{source_name} header {header} does not match the expected {expected} "
            f"in {file_path}. Nothing was written.")


def parquet_files_under(folder):
    """Every Parquet file below a folder, sorted so runs are repeatable."""
    return sorted(str(path) for path in Path(folder).rglob("*.parquet"))

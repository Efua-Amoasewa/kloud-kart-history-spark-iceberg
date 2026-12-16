"""
contracts.py -- stop loudly when a raw export does not match its schema.

Spark reads Parquet with the schema it is given: a renamed column comes back
as all nulls and a re-typed column can be cast without complaint, so a
changed export could flow through and quietly change Nana's numbers. Before
any stage reads a file, this module opens the file's footer (a few kilobytes,
not the data) and compares its columns and types with the expected schema in
schemas.py. Any difference stops the run with the file name and the exact
difference, which is what the "changed column" incident drill tests.

The same footer also says how many rows have no timestamp (each row group's
null count). Such a row belongs to no month, so the month filters would drop
it without a trace: the check stops the run instead, naming the file.
"""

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


# A changed export can break thousands of files; the message names this many
# and counts the rest, so the error stays readable.
MAX_FILES_SHOWN = 20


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


def rows_without_value(metadata, column):
    """
    Rows whose `column` is null, from the footer's row-group statistics.
    None if a row group carries no null count, so the file cannot prove it.
    """
    position = metadata.schema.names.index(column)
    missing = 0
    for group in range(metadata.num_row_groups):
        statistics = metadata.row_group(group).column(position).statistics
        if statistics is None or not statistics.has_null_count:
            return None
        missing += statistics.null_count
    return missing


def check_parquet_files(files, spark_schema, source_name, time_column):
    """
    Check every file's footer against spark_schema, and that no row lacks
    its time_column (the column that places a row in a month). time_column
    None skips that test, for files whose rows have no month (the catalogue).

    Returns the number of files checked. Raises SchemaContractError listing
    every failing file, so one run reports all problems at once.
    """
    expected = expected_arrow_types(spark_schema)
    failures = []
    for file_path in files:
        metadata = pq.read_metadata(file_path)
        problems = describe_differences(metadata.schema.to_arrow_schema(), expected)
        if not problems and time_column is not None:
            missing = rows_without_value(metadata, time_column)
            if missing is None:
                problems.append(f"no null counts for '{time_column}' to prove every "
                                f"row has one")
            elif missing:
                problems.append(f"{missing} rows have no '{time_column}', so they "
                                f"belong to no month")
        if problems:
            failures.append(f"{file_path}: " + "; ".join(problems))
    if failures:
        shown = "\n  ".join(failures[:MAX_FILES_SHOWN])
        hidden = len(failures) - MAX_FILES_SHOWN
        more = f"\n  ... and {hidden} more" if hidden > 0 else ""
        raise SchemaContractError(
            f"{len(failures)} {source_name} file(s) fail the contract. "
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

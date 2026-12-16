"""Shared utilities for identifiers, file archival, Spark initialization,
   source readers and Parquet persistence."""

import shutil
from pathlib import Path
import json
from uuid import uuid4
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql import SparkSession, DataFrame


def new_run_id() -> str:
    """Identify a pipeline execution."""
    return uuid4().hex


def new_batch_id() -> str:
    """Identify a newly registered source delivery."""
    return uuid4().hex


# ---------------------------------------------------------------------------
# Spark Session Initialization
# ---------------------------------------------------------------------------
def create_spark_session() -> SparkSession:
    """Initialize a reusable Spark session for local data processing."""

    spark = (
        SparkSession.builder
        .appName("YipitData-ARR-Pipeline")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ---------------------------------------------------------------------------
# BLOCK 01: Physical file validation
# ---------------------------------------------------------------------------
def validate_file(file_path: Path, file_pattern: str) -> None:
    """Validate incoming file availability and basic integrity."""

    if not file_path.is_file():
        raise FileNotFoundError(f"File not found: {file_path}")

    if not file_path.match(file_pattern):
        raise ValueError(f"Invalid file pattern: {file_path.name}")

    if file_path.stat().st_size == 0:
        raise ValueError(f"Empty file: {file_path.name}")


# ---------------------------------------------------------------------------
# BLOCK 02: File archival
# ---------------------------------------------------------------------------
def archive_file(
        file_path: Path,
        landing_dir: Path,
        batch_id: str
) -> Path:
    """Archive an original source file without modifying its contents."""

    batch_dir = landing_dir / f"batch_id={batch_id}"
    batch_dir.mkdir(parents=True, exist_ok=True)

    landing_path = batch_dir / file_path.name

    # Preserve existing archived files during retries.
    if landing_path.exists():
        return landing_path

    # Use a temporary file to prevent incomplete archival.
    temp_path = landing_path.with_suffix(landing_path.suffix + ".tmp")

    shutil.copy2(file_path, temp_path)
    temp_path.replace(landing_path)

    return landing_path


# ---------------------------------------------------------------------------
# BLOCK 03: CSV Reader
# ---------------------------------------------------------------------------
def read_csv(
        spark: SparkSession,
        file_path: Path,
        options: dict
) -> DataFrame:
    """Read raw CSV records using metadata-driven reader configurations."""

    # Disable schema inference to preserve raw source values.
    # Business data types are applied during Silver processing.
    return (
        spark.read
        .option("header", options.get("header", True))
        .option("delimiter", options.get("delimiter", ","))
        .option("encoding", options.get("encoding", "utf-8"))
        .option("inferSchema", False)
        .option("multiLine", True)
        .option("escape", '"')
        .option("mode", "FAILFAST")
        .csv(str(file_path))
    )


# ---------------------------------------------------------------------------
# BLOCK 04: JSON Reader
# ---------------------------------------------------------------------------
def read_json(
        spark: SparkSession,
        file_path: Path,
        options: dict
) -> DataFrame:
    """Read JSON records and normalize their structure into tabular data."""

    # Handle JSON objects where business identifiers are top-level keys.
    if options.get("structure") == "keyed_object":

        with file_path.open(
                "r", encoding=options.get("encoding", "utf-8")
        ) as file:
            data = json.load(file)

        key_field = options["key_field"]
        records = []

        # Preserve the original JSON key as a business identifier.
        for key, attributes in data.items():
            records.append(
                json.dumps({**attributes, key_field: key})
            )

        if not records:
            raise ValueError("JSON file contains no records")

        # Convert flattened JSON records into a Spark DataFrame.
        return (
            spark.read
            .option("primitivesAsString", True)
            .option("mode", "FAILFAST")
            .json(spark.sparkContext.parallelize(records))
        )

    # Handle standard JSON source files using Spark's native reader.
    return (
        spark.read
        .option("multiLine", True)
        .option("encoding", options.get("encoding", "utf-8"))
        .option("primitivesAsString", True)
        .option("mode", "FAILFAST")
        .json(str(file_path))
    )


# ---------------------------------------------------------------------------
# BLOCK 05: Configuration-driven file reader
# ---------------------------------------------------------------------------
def read_source_file(
        spark: SparkSession,
        file_path: Path,
        source_config: dict
) -> DataFrame:
    """
    Select the appropriate Spark reader using the registered
    file format and reader options from sources.yaml.
    """

    file_format = source_config["format"]
    options = source_config.get("reader_options", {})

    # Delegate source parsing to the corresponding file reader.
    if file_format == "csv":
        return read_csv(spark, file_path, options)

    if file_format == "json":
        return read_json(spark, file_path, options)

    raise ValueError(f"Unsupported file format: {file_format}")


# ---------------------------------------------------------------------------
# BLOCK 06: Parquet File Writer
# ---------------------------------------------------------------------------
def write_parquet(df: DataFrame, target_path: Path) -> int:
    """
    Persist a Spark DataFrame into Parquet and return the
    actual persisted record count for audit reconciliation.

    Only new or uncommitted batches should use this function.
    """

    target_path.parent.mkdir(parents=True, exist_ok=True)

    # Stage the output before publishing it to the Bronze destination.
    temp_path = target_path.with_name(
        "." + target_path.name + ".tmp"
    )

    df.write.mode("overwrite").parquet(str(temp_path))

    # Remove incomplete output belonging to the same batch during retries.
    if target_path.exists():
        shutil.rmtree(target_path)

    # Publish the completed batch directory.
    temp_path.replace(target_path)

    # Read the persisted dataset to verify the target record count.
    return df.sparkSession.read.parquet(str(target_path)).count()


# ---------------------------------------------------------------------------
# BLOCK 07: Parquet File Writer
# ---------------------------------------------------------------------------

def read_parquet(
        spark: SparkSession,
        paths: list[str]
) -> DataFrame:
    """Read multiple Parquet batch paths into a single DataFrame."""

    return spark.read.parquet(*paths)

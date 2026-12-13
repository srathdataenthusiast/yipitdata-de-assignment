"""
Landing to Bronze ingestion.

Read archived source files using metadata-driven configurations,
validate source structure, attach record-level lineage and persist
raw records into Bronze Parquet using PySpark.

Business transformations and record-level deduplication are
performed in the Silver layer.
"""

import logging
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType

from arr_pipeline.settings import Settings
from arr_pipeline.common import audit
from arr_pipeline.common.utils import read_source_file, write_parquet

logger = logging.getLogger(__name__)


def load_batch(
    con,
    spark: SparkSession,
    settings: Settings,
    source: dict,
    batch: dict,
    run_id: str
) -> dict:
    """Load a registered Landing batch into Bronze."""

    batch_id = batch["batch_id"]
    rows_received = None

    # BLOCK 01: Check batch eligibility before processing.
    if batch["status"] in ("COMMITTED", "QUARANTINED"):
        return batch

    try:
        # BLOCK 02: Read archived data using configured reader options.
        landing_path = Path(batch["landing_path"])

        df = read_source_file(
            spark,
            landing_path,
            source["source"]
        )

        rows_received = df.count()

        # BLOCK 03: Validate source structure against the registered contract.
        required = source["contract"]["required_fields"]
        missing = set(required) - set(df.columns)

        if missing:
            raise ValueError(f"Missing source columns: {missing}")

        if rows_received == 0:
            raise ValueError("Source contains no records")

        # BLOCK 04: Attach technical metadata to preserve record lineage.

        # Assign sequential record numbers in Spark reader order.
        # These are logical record numbers, not physical file line numbers.
        schema = StructType(
            df.schema.fields + [
                StructField("_source_row_number", LongType(), False)
            ]
        )

        indexed_rdd = df.rdd.zipWithIndex().map(
            lambda item: tuple(item[0]) + (item[1] + 1,)
        )

        df = spark.createDataFrame(indexed_rdd, schema)

        # Attach source, batch and pipeline execution identifiers.
        df = (
            df
            .withColumn("_source_id", F.lit(source["source_id"]))
            .withColumn("_source_file", F.lit(landing_path.name))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_run_id", F.lit(run_id))
            .withColumn(
                "_ingested_at",
                F.lit(datetime.now(timezone.utc))
            )
        )

        # BLOCK 05: Resolve the Bronze destination from source configuration.
        # Reuse the original batch date to maintain stable retry paths.
        ingest_date = audit.get_batch_date(con, batch_id)

        bronze_path = (
            settings.root
            / source["target"]["path"]
            / f"ingest_date={ingest_date}"
            / f"batch_id={batch_id}"
        )

        # BLOCK 06: Persist raw records and retrieve the written record count.
        rows_loaded = write_parquet(df, bronze_path)

        # BLOCK 07: Reconcile counts and finalize the batch audit.
        audit.finish_batch(
            con,
            batch_id,
            run_id,
            status="COMMITTED",
            rows_received=rows_received,
            rows_loaded=rows_loaded,
            rows_rejected=0
        )

        logger.info(
            "Bronze loaded: %s | Records: %s",
            source["source_name"],
            rows_loaded
        )

        return {
            "batch_id": batch_id,
            "status": "COMMITTED",
            "rows_loaded": rows_loaded,
            "bronze_path": str(bronze_path)
        }

    except Exception as exc:

        # BLOCK 08: Record processing failures for auditing and recovery.
        audit.finish_batch(
            con,
            batch_id,
            run_id,
            status="FAILED",
            rows_received=rows_received,
            error=str(exc)
        )

        raise
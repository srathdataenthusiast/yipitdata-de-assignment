"""
Pipeline entry point.

Handle CLI arguments, discover source files, orchestrate pipeline
stages and manage shared Spark and DuckDB resources.
"""

import argparse
import logging
from pathlib import Path
from datetime import datetime, timezone

from arr_pipeline.settings import Settings
from arr_pipeline.common import audit
from arr_pipeline.common.database import connect
from arr_pipeline.common.source_config import (
    load_sources,
    get_enabled_sources
)
from arr_pipeline.common.utils import (
    new_run_id,
    create_spark_session
)
from arr_pipeline.ingestion import (
    source_to_landing,
    landing_to_bronze
)
from arr_pipeline.processing.bronze_to_silver import (
    run_bronze_to_silver
)
from arr_pipeline.processing.silver_to_gold import (
    run_silver_to_gold
)
from arr_pipeline.ai.embeddings import generate_embeddings

from arr_pipeline.serving.exports import (
    export_warehouse_tables,
    export_ai_articles
)
logger = logging.getLogger(__name__)


def utc_now():
    """Return the current UTC timestamp."""

    return datetime.now(timezone.utc).replace(tzinfo=None)


# ---------------------------------------------------------------------------
# BLOCK 01: Discover source files
# ---------------------------------------------------------------------------
def discover_files(settings: Settings, sources: list[dict]):
    """Discover incoming files using registered source configurations."""

    deliveries = []

    for source in sources:

        inbox_path = settings.root / source["source"]["path"]
        file_pattern = source["source"]["file_pattern"]

        for file_path in sorted(inbox_path.glob(file_pattern)):

            if file_path.is_file():
                deliveries.append((source, file_path))

    return deliveries


# ---------------------------------------------------------------------------
# BLOCK 02: Pipeline execution
# ---------------------------------------------------------------------------
def run_pipeline(settings: Settings, args) -> int:
    """Execute pipeline stages using shared runtime resources."""

    # -----------------------------------------------------------------------
    # STEP 01: Pipeline initialization
    # -----------------------------------------------------------------------

    run_id = new_run_id()
    spark = None

    # Determine the final stage requested through the CLI.
    if args.command == "ingest":
        stop_after = "ingest"
    else:
        stop_after = args.stop_after

    # Create runtime directories.
    for folder in settings.all_runtime_dirs():
        folder.mkdir(parents=True, exist_ok=True)

    with connect(settings) as con:

        # Register the current pipeline execution.
        audit.start_run(
            con,
            run_id=run_id,
            started_at=utc_now(),
            command=args.command
        )

        logger.info("Pipeline run started: %s", run_id)

        try:

            # ---------------------------------------------------------------
            # STEP 02: Load source configurations
            # ---------------------------------------------------------------

            sources = get_enabled_sources(
                load_sources(settings.sources_config_path)
            )

            # ---------------------------------------------------------------
            # STEP 03: Identify incoming source files
            # ---------------------------------------------------------------

            if args.command == "ingest":

                source_lookup = {
                    source["source_name"]: source
                    for source in sources
                }

                if args.source not in source_lookup:
                    raise ValueError(
                        f"Unknown or disabled source: {args.source}"
                    )

                if not args.file.is_file():
                    raise FileNotFoundError(args.file)

                deliveries = [
                    (source_lookup[args.source], args.file)
                ]

            else:

                deliveries = discover_files(settings, sources)

            if not deliveries:
                logger.warning("No incoming files found.")

            # ===============================================================
            # STAGE 01: Source -> Landing -> Bronze
            # ===============================================================

            logger.info("Starting Stage 01: Ingestion")

            for source, file_path in deliveries:

                # Archive the source file and register the batch.
                batch = source_to_landing.land_file(
                    con,
                    settings,
                    source,
                    file_path,
                    run_id
                )

                # Skip batches already processed into Bronze.
                if batch["status"] in ("COMMITTED", "QUARANTINED"):
                    continue

                # Initialize Spark only when required.
                if spark is None:
                    spark = create_spark_session()

                # Read Landing data and persist Bronze Parquet.
                landing_to_bronze.load_batch(
                    con,
                    spark,
                    settings,
                    source,
                    batch,
                    run_id
                )

            logger.info("Stage 01: Ingestion completed")

            # ===============================================================
            # STAGE 02: Bronze -> Silver
            # ===============================================================

            if stop_after != "ingest":

                logger.info("Starting Stage 02: Bronze to Silver")

                # Bronze may have skipped all previously committed batches.
                # Initialize Spark if it was not required during ingestion.
                if spark is None:
                    spark = create_spark_session()

                run_bronze_to_silver(
                    con,
                    spark,
                    settings,
                    sources,
                    run_id
                )

                logger.info("Stage 02: Bronze to Silver completed")

            # ===============================================================
            # STAGE 03: Silver -> Gold
            # ===============================================================

            if stop_after in ("gold","serving"):
                logger.info("Starting Stage 03: Silver to Gold")

                run_silver_to_gold(
                    con,
                    run_id
                )

                logger.info("Stage 03: Silver to Gold completed")

            # ===============================================================
            # STAGE 04: Embeddings and CSV exports
            # ===============================================================

            if stop_after == "serving":
                logger.info("Starting Stage 04: Serving")

                # Export modeled warehouse tables.
                export_warehouse_tables(con, settings)

                # Generate embeddings and related article IDs.
                generate_embeddings(con)

                # Export the qualifying AI article dataset.
                export_ai_articles(con, settings)

                logger.info("Stage 04: Serving completed")

            # ===============================================================
            # STEP 04: Finalize successful execution
            # ===============================================================

            audit.finish_run(
                con,
                run_id=run_id,
                status="SUCCEEDED",
                error=None,
                finished_at=utc_now()
            )

            logger.info(
                "Pipeline run %s completed through %s",
                run_id,
                stop_after
            )

            return 0

        except Exception as exc:

            # Record pipeline failure and preserve the error details.
            logger.exception("Pipeline run failed: %s", run_id)

            audit.finish_run(
                con,
                run_id=run_id,
                status="FAILED",
                error=str(exc),
                finished_at=utc_now()
            )

            return 1

        finally:

            # Release the shared SparkSession after pipeline execution.
            # DuckDB cleanup is managed by the connection context manager.
            if spark is not None:

                try:
                    spark.stop()

                except Exception:
                    logger.exception("Spark cleanup failed")


# ---------------------------------------------------------------------------
# BLOCK 03: Command-line interface
# ---------------------------------------------------------------------------
def main():

    parser = argparse.ArgumentParser(
        description="YipitData ARR Pipeline"
    )

    parser.add_argument(
        "-v", "--verbose",
        action="store_true"
    )

    commands = parser.add_subparsers(
        dest="command",
        required=True
    )

    # Execute the pipeline up to the requested stage.
    run_parser = commands.add_parser("run")

    run_parser.add_argument(
        "--stop-after",
        choices=["ingest", "silver", "gold","serving"],
        default="serving",
        help="Final pipeline stage to execute"
    )

    # Process an individual source file.
    ingest_parser = commands.add_parser("ingest")

    ingest_parser.add_argument("--source", required=True)
    ingest_parser.add_argument("--file", type=Path, required=True)

    # Display pipeline and batch audit status.
    commands.add_parser("status")

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    settings = Settings.from_env()

    # Status reporting does not require Spark.
    if args.command == "status":

        with connect(settings) as con:
            print(audit.status_report(con))

        return 0

    return run_pipeline(settings, args)


if __name__ == "__main__":
    raise SystemExit(main())
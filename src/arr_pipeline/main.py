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

logger = logging.getLogger(__name__)


def utc_now():
    """Return the current UTC timestamp."""

    return datetime.now(timezone.utc).replace(tzinfo=None)


# ---------------------------------------------------------------------------
# BLOCK 01: Discover source files
# ---------------------------------------------------------------------------
def discover_files(settings, sources):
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
def run_pipeline(settings, args):
    """Execute pipeline stages using shared runtime resources."""

    run_id = new_run_id()
    spark = None

    # Create required runtime directories.
    for folder in settings.all_runtime_dirs():
        folder.mkdir(parents=True, exist_ok=True)

    with connect(settings) as con:

        # Register the pipeline execution.
        audit.start_run(
            con,
            run_id=run_id,
            started_at=utc_now(),
            command=args.command
        )

        try:

            # Load active source configurations.
            sources = get_enabled_sources(
                load_sources(settings.sources_config_path)
            )

            # Discover files or process a specific CLI delivery.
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

            # ---------------------------------------------------------------
            # STAGE 01: Source -> Landing -> Bronze
            # ---------------------------------------------------------------
            for source, file_path in deliveries:

                batch = source_to_landing.land_file(
                    con,
                    settings,
                    source,
                    file_path,
                    run_id
                )

                # Skip previously processed batches.
                if batch["status"] in ("COMMITTED", "QUARANTINED"):
                    continue

                # Initialize Spark once and reuse it across processing stages.
                if spark is None:
                    spark = create_spark_session()

                landing_to_bronze.load_batch(
                    con,
                    spark,
                    settings,
                    source,
                    batch,
                    run_id
                )

            # STAGE 02: Bronze -> Silver (pending)
            # STAGE 03: Silver -> Gold (pending)
            # STAGE 04: Embeddings and exports (pending)

            audit.finish_run(
                con,
                run_id=run_id,
                status="SUCCEEDED",
                error=None,
                finished_at=utc_now()
            )

            logger.info("Ingestion run %s completed", run_id)

            return 0

        except Exception as exc:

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

    # Execute the pipeline.
    run_parser = commands.add_parser("run")

    run_parser.add_argument(
        "--stop-after",
        choices=["ingest"]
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

    if args.command == "status":

        with connect(settings) as con:
            print(audit.status_report(con))

        return 0

    return run_pipeline(settings, args)


if __name__ == "__main__":
    raise SystemExit(main())
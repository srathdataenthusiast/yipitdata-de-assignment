"""Central pipeline runner.

This is the only file that knows the ORDER of the pipeline stages.
cli.py calls it; each stage does its own work in stages/.

Every stage is safe to re-run: it only processes data it has not
processed before. If a stage fails, the run stops and is marked FAILED;
running the pipeline again continues from where it stopped.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from arr_pipeline.common.source_config import load_sources, get_enabled_sources
from arr_pipeline.common.utils import new_run_id
from arr_pipeline.common.database import connect
from arr_pipeline.common import audit
from arr_pipeline.settings import Settings
from arr_pipeline.ingestion import source_to_landing

logger = logging.getLogger(__name__)

# Stages in the order they run. Later phases add more names here.
STAGE_ORDER = ["ingest"]


@dataclass
class Delivery:
    """One file waiting to be processed."""
    source: str  # e.g. "tech_news"
    path: Path


@dataclass
class RunSummary:
    """What happened during one pipeline run."""
    run_id: str
    status: str = "RUNNING"  # RUNNING | SUCCEEDED | FAILED
    stage_results: dict[str, str] = field(default_factory=dict)
    error: str | None = None


def utc_now() -> datetime:
    """Current time in UTC (stored without timezone info, as DuckDB expects)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


# ===========================================================================
# Public entry points (called by cli.py)
# ===========================================================================

def run_pipeline(settings: Settings,
                 deliveries: list[Delivery] | None = None,
                 stop_after: str | None = None) -> RunSummary:
    """
    Run the pipeline from start to finish (or until 'stop after').

    :param settings:
    :param deliveries: the files to load. None means "look in the inbox"
    :param stop_after: name of the last stage to run. e.g. "ingest"
    :return:
    """
    # =======================================================================
    # BLOCK 0: Pipeline Initialization
    # =======================================================================

    # Generate a unique run ID to track this pipeline execution, every execution has its own
    # identity for auditing and troubleshooting.

    summary = RunSummary(run_id=new_run_id())

    # Create runtime directories required for a fresh installation.
    for folder in settings.all_runtime_dirs():
        folder.mkdir(parents=True, exist_ok=True)

    # Initialise DuckDB and creates control tables and register the current run
    con = connect(settings)

    try:

        run_registry.start_run(
            con,
            run_id=summary.run_id,
            started_at=utc_now()
        )
        logger.info("Run %s started", summary.run_id)
        # ---- Block 1: discover deliveries ------------------------------------

        # Discover source incoming/inbox files unless explicit deliveries are provided by CLI.
        if deliveries is None:
            deliveries = discover_inbox_deliveries(settings)
        if not deliveries:
            logger.warning("No files to process.")

        # ---- Block 2: Ingestion (landing + bronze) ------------------------------
        # ---------------------------------------------------------------------

        # Process each delivery and and capture its ingestion outcome.

        for delivery in deliveries:
            result = ingest.ingest_file(con,
                                        settings,
                                        delivery.source,
                                        delivery.path,
                                        run_id=summary.run_id)

            # Track ingestion results independently for each incoming file.
            summary.stage_results[f"ingest {delivery.source}/{delivery.path}"] = str(result)

        # Support independent execution and testing of individual stages.
        if stop_after == "ingest":
            return finish(con, summary, "SUCCEEDED")

        # ---- Block 3: standardize (bronze -> silver) ---------------- LATER ----
        # ---- Block 4: resolve companies + enrich -------------------- LATER ----
        # ---- Block 5: data quality gate ----------------------------- LATER ----
        # ---- Block 6: build gold tables ----------------------------- LATER ----
        # ---- Block 7: embeddings + similar articles ----------------- LATER ----
        # ---- Block 8: publish views + CSV exports ------------------- LATER ----

        # ---- Block 9: finalize ----------------------------------------------

        # Persist successful execution status and return the run summary
        return finish(con, summary, "SUCCEEDED")

    except Exception as exc:
        # Any stage failure ends the run. Full traceback goes to the log.
        logger.exception("Run %s failed", summary.run_id)
        summary.error = f"{type(exc).__name__}: {exc}"
        return finish(con, summary, "FAILED")

    finally:
        con.close()


def pipeline_status(settings: Settings) -> str:
    """A readable report of loaded batches and record counts (used by `arr-pipeline status`)."""
    con = connect(settings)
    try:
        return run_registry.status_report(con)
    finally:
        con.close()


# ===========================================================================
# Helpers
# ===========================================================================


def discover_inbox_deliveries(settings: Settings) -> list[Delivery]:
    """Discover incoming files using registered source configurations."""

    found = []

    # Retrieve active sources in their configured processing order.
    sources = load_sources(settings.sources_config_path)
    enabled_sources = get_enabled_sources(sources)

    for source in enabled_sources:

        # Retrieve the incoming directory and file discovery pattern.
        source_name = source["source_name"]
        inbox_path = settings.root / source["source"]["path"]
        file_pattern = source["source"]["file_pattern"]

        if not inbox_path.is_dir():
            logger.warning("Source directory not found: %s", inbox_path)
            continue

        # Register all matching files for ingestion.
        for path in sorted(inbox_path.glob(file_pattern)):
            if path.is_file():
                found.append(Delivery(source=source_name, path=path))

    return found


def finish(conn, summary: RunSummary, status: str) -> RunSummary:
    """Record the final status of the run and return the summary."""
    summary.status = status
    run_registry.finish_run(conn,
                            run_id=summary.run_id,
                            status=status,
                            error=summary.error, finished_at=utc_now())
    logger.info("Run %s %s", summary.run_id, status)
    return summary

"""
Manage operational auditing for the ingestion pipeline.

Responsibilities:
- Pipeline execution tracking
- File registration and duplicate detection
- Batch status and failure recovery
- Record count reconciliation
- Operational metrics and reporting
"""

from datetime import datetime, timezone

import duckdb

from arr_pipeline.common.utils import new_batch_id
from arr_pipeline.common.database import transaction


# ---------------------------------------------------------------------------
# BLOCK 01: Pipeline execution tracking
# ---------------------------------------------------------------------------

def start_run(
        con: duckdb.DuckDBPyConnection,
        run_id: str,
        started_at: datetime,
        command: str = "run"
) -> None:
    """Register a new pipeline execution."""

    # Register the execution before any source processing begins.
    con.execute(
        """
        INSERT INTO meta.pipeline_runs
            (run_id, command, status, started_at)
        VALUES (?, ?, 'RUNNING', ?)
        """,
        [run_id, command, started_at]
    )


def finish_run(
        con: duckdb.DuckDBPyConnection,
        run_id: str,
        status: str,
        error: str | None,
        finished_at: datetime
) -> None:
    """Persist the final execution status and failure details."""

    con.execute(
        """
        UPDATE meta.pipeline_runs
        SET status = ?,
            finished_at = ?,
            error_message = ?
        WHERE run_id = ?
        """,
        [status, finished_at, error, run_id]
    )


# ---------------------------------------------------------------------------
# BLOCK 02: File-level duplicate detection
# ---------------------------------------------------------------------------

def find_batch(
        con: duckdb.DuckDBPyConnection,
        source_id: str,
        file_name: str
) -> dict | None:
    """Check whether the incoming file is already registered."""

    # Source ID and filename together identify a unique delivery.
    result = con.execute(
        """
        SELECT batch_id, status, landing_path
        FROM meta.batch_manifest
        WHERE source_id = ? AND file_name = ?
        """,
        [source_id, file_name]
    ).fetchone()

    if result is None:
        return None

    return {
        "batch_id": result[0],
        "status": result[1],
        "landing_path": result[2]
    }


# ---------------------------------------------------------------------------
# BLOCK 03: Batch registration and recovery
# ---------------------------------------------------------------------------

def register_batch(
        con: duckdb.DuckDBPyConnection,
        source: dict,
        file_name: str,
        run_id: str
) -> dict:
    """Register a new delivery or retrieve an existing batch."""

    existing = find_batch(con, source["source_id"], file_name)

    if existing is not None:

        # Retry failed or interrupted deliveries using the original batch ID.
        if existing["status"] in ("FAILED", "RECEIVED"):
            con.execute(
                """
                UPDATE meta.batch_manifest
                SET status = 'RECEIVED',
                    run_id = ?,
                    error_message = NULL,
                    rows_received = NULL,
                    rows_loaded = NULL,
                    rows_rejected = NULL,
                    committed_at = NULL
                WHERE batch_id = ?
                """,
                [run_id, existing["batch_id"]]
            )

            existing["status"] = "RECEIVED"

        # The ingestion stage skips committed and quarantined batches.
        return existing

    # Generate an identity only for a previously unregistered delivery.
    batch_id = new_batch_id()

    con.execute(
        """
        INSERT INTO meta.batch_manifest
            (batch_id, source_id, source_name, vendor,
             file_name, status, run_id, registered_at)
        VALUES (?, ?, ?, ?, ?, 'RECEIVED', ?, ?)
        """,
        [
            batch_id,
            source["source_id"],
            source["source_name"],
            source["vendor"],
            file_name,
            run_id,
            datetime.now(timezone.utc).replace(tzinfo=None)
        ]
    )

    return {
        "batch_id": batch_id,
        "status": "RECEIVED",
        "landing_path": None
    }


def record_landing(
        con: duckdb.DuckDBPyConnection,
        batch_id: str,
        landing_path: str
) -> None:
    """Record the location of the archived source file."""

    # Preserve the link between the batch and its original source data.
    con.execute(
        """
        UPDATE meta.batch_manifest
        SET landing_path = ?
        WHERE batch_id = ?
        """,
        [landing_path, batch_id]
    )


# ---------------------------------------------------------------------------
# BLOCK 04: Record count reconciliation
# ---------------------------------------------------------------------------

def reconcile_counts(
        rows_received: int,
        rows_loaded: int,
        rows_rejected: int
) -> None:
    """Ensure every incoming record is accounted for."""

    # Prevent silent record loss or unexpected record duplication.
    if rows_received != rows_loaded + rows_rejected:
        raise ValueError(
            f"Reconciliation failed: "
            f"received={rows_received}, "
            f"loaded={rows_loaded}, "
            f"rejected={rows_rejected}"
        )


# ---------------------------------------------------------------------------
# BLOCK 05: Operational metrics
# ---------------------------------------------------------------------------

def record_metrics(
        con: duckdb.DuckDBPyConnection,
        run_id: str,
        batch_id: str,
        stage: str,
        metrics: dict
) -> None:
    """Persist record counts and processing statistics."""

    recorded_at = datetime.now(timezone.utc).replace(tzinfo=None)

    # Store each metric independently for monitoring and reconciliation.
    for metric, value in metrics.items():
        con.execute(
            """
            INSERT INTO meta.stage_metrics
                (run_id, batch_id, stage, metric, value, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            [run_id, batch_id, stage, metric, value, recorded_at]
        )


# ---------------------------------------------------------------------------
# BLOCK 06: Batch finalization
# ---------------------------------------------------------------------------

def finish_batch(
        con: duckdb.DuckDBPyConnection,
        batch_id: str,
        run_id: str,
        status: str,
        rows_received: int | None = None,
        rows_loaded: int | None = None,
        rows_rejected: int | None = None,
        error: str | None = None
) -> None:
    """Finalize batch status and persist processing metrics."""

    if status not in ("COMMITTED", "FAILED", "QUARANTINED"):
        raise ValueError(f"Invalid final batch status: {status}")

    committed_at = None

    # A successful batch must pass reconciliation before being committed.
    if status == "COMMITTED":

        if None in (rows_received, rows_loaded, rows_rejected):
            raise ValueError("Missing reconciliation counts")

        reconcile_counts(rows_received, rows_loaded, rows_rejected)

        committed_at = datetime.now(timezone.utc).replace(tzinfo=None)

    metrics = {
        "rows_received": rows_received,
        "rows_loaded": rows_loaded,
        "rows_rejected": rows_rejected
    }

    # Persist only metrics whose values are available.
    metrics = {
        name: value
        for name, value in metrics.items()
        if value is not None
    }

    # Update batch status and audit metrics within one database transaction.
    with transaction(con):

        con.execute(
            """
            UPDATE meta.batch_manifest
            SET status = ?,
                rows_received = ?,
                rows_loaded = ?,
                rows_rejected = ?,
                committed_at = ?,
                error_message = ?,
                run_id = ?
            WHERE batch_id = ?
            """,
            [
                status,
                rows_received,
                rows_loaded,
                rows_rejected,
                committed_at,
                error,
                run_id,
                batch_id
            ]
        )

        record_metrics(con, run_id, batch_id, "ingest", metrics)


# ---------------------------------------------------------------------------
# BLOCK 07: Operational audit reporting
# ---------------------------------------------------------------------------

def status_report(con: duckdb.DuckDBPyConnection) -> str:
    """Display pipeline execution history and batch processing results."""

    runs = con.execute(
        """
        SELECT *
        FROM meta.pipeline_runs
        ORDER BY started_at DESC
        """
    ).fetchdf()

    batches = con.execute(
        """
        SELECT *
        FROM meta.batch_manifest
        ORDER BY registered_at DESC
        """
    ).fetchdf()

    return (
            "Pipeline Runs:\n"
            + runs.to_string(index=False)
            + "\n\nBatch Manifest:\n"
            + batches.to_string(index=False)
    )


# ---------------------------------------------------------------------------
# BLOCK 08: Retrieve original batch registration date
# ---------------------------------------------------------------------------


def get_batch_date(con, batch_id: str):
    """Get the original batch date to reuse the same Bronze location during retries."""

    result = con.execute(
        """
        SELECT CAST(registered_at AS DATE)
        FROM meta.batch_manifest
        WHERE batch_id = ?
        """,
        [batch_id]
    ).fetchone()

    if result is None:
        raise ValueError(f"Batch not found: {batch_id}")

    return result[0]


# ---------------------------------------------------------------------------
# BLOCK 09: Retrieve batch paths for a registered source
# ---------------------------------------------------------------------------
def get_batch_paths(
        con,
        settings,
        source: dict,
        layer: str,
        status: str
) -> list[str]:
    """Retrieve file or directory paths for a source and processing status."""

    # BLOCK 01: Validate the requested data layer.
    if layer not in ("landing", "bronze"):
        raise ValueError(f"Unsupported layer: {layer}")

    # BLOCK 02: Retrieve batch information from the manifest.
    batches = con.execute(
        """
        SELECT batch_id,
               CAST(registered_at AS DATE),
               landing_path
        FROM meta.batch_manifest
        WHERE source_id = ?
          AND status = ?
        ORDER BY registered_at, batch_id
        """,
        [source["source_id"], status]
    ).fetchall()

    paths = []

    # BLOCK 03: Retrieve archived source file paths for Landing.
    if layer == "landing":

        for batch_id, ingest_date, landing_path in batches:

            if landing_path:
                paths.append(landing_path)

    # BLOCK 04: Construct partition directory paths for Bronze.
    elif layer == "bronze":

        bronze_root = settings.root / source["target"]["path"]

        for batch_id, ingest_date, landing_path in batches:
            path = f"{bronze_root}/ingest_date={ingest_date}/batch_id={batch_id}"
            paths.append(path)

    return paths

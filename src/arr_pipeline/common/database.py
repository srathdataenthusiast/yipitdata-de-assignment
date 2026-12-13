"""
Manage DuckDB database connections, schema initialization
and transaction management.

Centralizing database access ensures consistent connection handling,
resource cleanup and schema initialization across all pipeline stages.
"""

from contextlib import contextmanager
import logging

import duckdb

from arr_pipeline.settings import Settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# BLOCK 01: Connection Lifecycle
# ---------------------------------------------------------------------------
@contextmanager
def connect(settings: Settings):
    """
    Open a managed DuckDB connection and release it after use.

    :param settings: Pipeline configuration containing database and DDL paths.
    :yield: Active DuckDB connection available to the calling component.
    """

    # Ensure the database directory exists before establishing a connection.
    settings.warehouse_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        # Open the persistent database using DuckDB's native context manager.
        # The connection is automatically closed when the context exits.
        with duckdb.connect(str(settings.warehouse_path)) as con:

            # Initialize the required schemas and control tables before
            # allowing pipeline components to execute database operations.
            apply_ddl(con, settings)

            # Pass the active connection to the caller while keeping
            # its lifecycle managed within this context.
            yield con

    except duckdb.Error:
        # Capture database failures with the complete traceback and
        # propagate the exception to the calling pipeline component.
        logger.exception("DuckDB operation failed")
        raise


# ---------------------------------------------------------------------------
# BLOCK 02: Schema Initialization
# ---------------------------------------------------------------------------
def apply_ddl(
        con: duckdb.DuckDBPyConnection,
        settings: Settings
) -> None:
    """
    Initialize warehouse schemas using version-controlled SQL files.

    :param con: Active DuckDB connection.
    :param settings: Configuration containing the DDL directory path.
    """

    # Discover SQL definition files in a deterministic execution order.
    # New schema definitions can be added without changing Python code.
    sql_files = sorted(settings.ddl_dir.glob("*.sql"))

    # Stop initialization if database schema definitions are unavailable.
    if not sql_files:
        raise FileNotFoundError(
            f"No DDL files found in {settings.ddl_dir}"
        )

    # Execute each DDL file to initialize the required database objects.
    # CREATE IF NOT EXISTS allows safe initialization on repeated runs.
    for sql_file in sql_files:
        logger.debug("Applying DDL: %s", sql_file.name)
        con.execute(sql_file.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# BLOCK 03: Transaction Management
# ---------------------------------------------------------------------------
@contextmanager
def transaction(con: duckdb.DuckDBPyConnection):
    """
    Execute related database operations within a single transaction.

    Ensures atomicity by committing successful operations together
    or rolling back changes when an exception occurs.

    :param con: Active DuckDB connection.
    :yield: Connection within the active transaction.
    """

    # Begin an explicit transaction before executing related SQL statements.
    con.begin()

    try:
        # Allow the calling component to execute database operations
        # within the same transaction boundary.
        yield con

        # Persist database changes only after successful execution.
        con.commit()

    except Exception:
        # Undo uncommitted database changes to prevent partial updates.
        con.rollback()

        # Propagate the failure so the pipeline can handle and audit it.
        raise

"""
Manage DuckDB database connections, schema initialization
and transaction management.

Centralizing database access ensures consistent connection handling,
resource cleanup and schema initialization across all pipeline stages.
"""

from contextlib import contextmanager
import logging

import duckdb
from pathlib import Path
from pyspark.sql import DataFrame
from arr_pipeline.common.utils import write_parquet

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


# ---------------------------------------------------------------------------
# BLOCK 03: Write to DuckDb from Spark
# ---------------------------------------------------------------------------

def write_to_duckdb(
        con,
        df: DataFrame,
        target_table: str,
        staging_path: Path,
        write_mode: str,
        business_key: list[str] | None = None
) -> int:
    """Write Spark records into DuckDB using Parquet as an interchange format."""

    # BLOCK 01: Validate write parameters.
    if write_mode not in ("overwrite", "append", "merge"):
        raise ValueError(f"Unsupported write mode: {write_mode}")

    if write_mode == "merge" and not business_key:
        raise ValueError("Business key is required for MERGE")

    schema_name, table_name = target_table.split(".")

    # Validate identifiers before constructing dynamic SQL.
    identifiers = [schema_name, table_name] + df.columns

    if not all(name.isidentifier() for name in identifiers):
        raise ValueError("Invalid SQL identifier")

    target_table = f'"{schema_name}"."{table_name}"'

    # BLOCK 02: Write the Spark DataFrame into staging Parquet.
    rows_written = write_parquet(df, staging_path)

    parquet_path = str(staging_path / "*.parquet")

    # BLOCK 03: Initialize the target schema and table if required.
    con.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"')

    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {target_table} AS
        SELECT *
        FROM read_parquet(?)
        WHERE FALSE
        """,
        [parquet_path]
    )

    # BLOCK 04: Overwrite existing records.
    if write_mode == "overwrite":

        con.execute(f"DELETE FROM {target_table}")

        con.execute(
            f"""
            INSERT INTO {target_table} BY NAME
            SELECT * FROM read_parquet(?)
            """,
            [parquet_path]
        )

    # BLOCK 05: Append new records.
    elif write_mode == "append":

        con.execute(
            f"""
            INSERT INTO {target_table} BY NAME
            SELECT * FROM read_parquet(?)
            """,
            [parquet_path]
        )

    # BLOCK 06: Insert or update records using business keys.
    elif write_mode == "merge":

        if not set(business_key).issubset(df.columns):
            raise ValueError("Business key columns are missing")

        # Ensure incoming records have valid, unique business keys.
        keys = ", ".join(f'"{key}"' for key in business_key)

        null_check = " OR ".join(
            f'"{key}" IS NULL' for key in business_key
        )

        invalid_keys = con.execute(
            f"""
            SELECT {keys}
            FROM read_parquet(?)
            GROUP BY {keys}
            HAVING COUNT(*) > 1 OR {null_check}
            LIMIT 1
            """,
            [parquet_path]
        ).fetchone()

        if invalid_keys:
            raise ValueError("Duplicate or null business keys found")

        # Construct the MERGE join condition.
        merge_condition = " AND ".join(
            f'target."{key}" = source."{key}"'
            for key in business_key
        )

        # Construct the column update expressions.
        update_columns = ", ".join(
            f'"{column}" = source."{column}"'
            for column in df.columns
        )

        con.execute(
            f"""
            MERGE INTO {target_table} AS target
            USING (
                SELECT * FROM read_parquet(?)
            ) AS source
            ON {merge_condition}
            WHEN MATCHED THEN
                UPDATE SET {update_columns}
            WHEN NOT MATCHED THEN
                INSERT BY NAME
            """,
            [parquet_path]
        )

    logger.info(
        "DuckDB write completed: %s | Mode: %s | Staged rows: %s",
        target_table,
        write_mode,
        rows_written
    )

    return rows_written

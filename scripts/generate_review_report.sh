#!/usr/bin/env bash

set -euo pipefail

# Resolve the repository root.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

DUCKDB_CLI=".venv/bin/duckdb"
WAREHOUSE="warehouse/arr_warehouse.duckdb"
QUERY_FILE="sql/queries/warehouse_review.sql"
REPORT_FILE="docs/sample_outputs/warehouse_review.txt"

# Validate required files.
if [ ! -x "$DUCKDB_CLI" ]; then
    echo "DuckDB CLI is missing. Follow setup.md."
    exit 1
fi

if [ ! -f "$WAREHOUSE" ]; then
    echo "Warehouse not found. Run: arr-pipeline run"
    exit 1
fi

mkdir -p docs/sample_outputs

# Generate a readable report and display it in the terminal.
{
    echo "YIPITDATA - WAREHOUSE REVIEW REPORT"
    echo "Generated at: $(date -u)"
    echo "DuckDB version: $("$DUCKDB_CLI" --version)"
    echo "========================================"

    "$DUCKDB_CLI" -bail -readonly "$WAREHOUSE" < "$QUERY_FILE"

} | tee "$REPORT_FILE"

echo ""
echo "Report saved to: $REPORT_FILE"
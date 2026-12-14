#!/usr/bin/env bash

set -euo pipefail

# Resolve the repository root independently of the current directory.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$ROOT_DIR"

DUCKDB_CLI="$ROOT_DIR/.venv/bin/duckdb"
WAREHOUSE="$ROOT_DIR/warehouse/arr_warehouse.duckdb"

# Validate the required CLI installation.
if [ ! -x "$DUCKDB_CLI" ]; then
    echo "DuckDB CLI is missing."
    echo "Install dependencies using:"
    echo ".venv/bin/python -m pip install -r requirements.txt"
    exit 1
fi

# Validate warehouse availability.
if [ ! -f "$WAREHOUSE" ]; then
    echo "Warehouse not found."
    echo "Activate the virtual environment and run: arr-pipeline run"
    exit 1
fi

echo "Opening ARR warehouse in read-only mode..."
"$DUCKDB_CLI" --version

exec "$DUCKDB_CLI" -readonly "$WAREHOUSE"
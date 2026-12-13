"""Read raw source files without applying business transformations."""

import json
from pathlib import Path

import pandas as pd


# ---------------------------------------------------------------------------
# BLOCK 01: CSV Reader
# ---------------------------------------------------------------------------
def read_csv(file_path: Path, options: dict) -> pd.DataFrame:
    """Read CSV records while preserving original source values."""

    # Prevent automatic type inference and preserve messy source values
    # for downstream cleaning and validation.
    return pd.read_csv(
        file_path,
        encoding=options.get("encoding", "utf-8"),
        sep=options.get("delimiter", ","),
        header=0 if options.get("header", True) else None,
        dtype=str,
        keep_default_na=False
    )


# ---------------------------------------------------------------------------
# BLOCK 02: JSON Reader
# ---------------------------------------------------------------------------
def read_json(file_path: Path, options: dict) -> pd.DataFrame:
    """Read JSON records and convert them into tabular data."""

    with file_path.open(
        "r", encoding=options.get("encoding", "utf-8")
    ) as file:
        data = json.load(file)

    # Convert keyed JSON objects into individual records while
    # retaining the original key as a source field.
    if options.get("structure") == "keyed_object":

        key_field = options["key_field"]
        records = []

        for key, attributes in data.items():
            records.append({**attributes, key_field: key})

        return pd.DataFrame(records, dtype=object)

    return pd.DataFrame(data, dtype=object)


# ---------------------------------------------------------------------------
# BLOCK 03: Reader Selection
# ---------------------------------------------------------------------------
def read_source(file_path: Path, source: dict) -> pd.DataFrame:
    """Select the appropriate reader using source configuration."""

    file_format = source["format"]
    options = source.get("reader_options", {})

    if file_format == "csv":
        return read_csv(file_path, options)

    if file_format == "json":
        return read_json(file_path, options)

    raise ValueError(f"Unsupported file format: {file_format}")
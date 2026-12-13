"""Central pipeline configuration.

Every folder and file path the pipeline uses is defined here, built from
ONE root folder. This file only describes paths: it does not create
folders, open databases, or contain business rules.

Two kinds of paths:
- Code paths (sql/ddl): always inside the repository.
- Data paths (data/, warehouse/, outputs/): built from `root`, so tests
  can point the whole pipeline at a temporary folder.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# ---------------------------------------------------------------------------
# BLOCK 01: Repository root and environment override
# ---------------------------------------------------------------------------
# This file lives at: <repo>/src/arr_pipeline/settings.py
#   parents[0] = arr_pipeline/
#   parents[1] = src/
#   parents[2] = <repo>       <- the project root
# Works when the project is installed with `pip install -e .`
REPO_ROOT: Path = Path(__file__).resolve().parents[2]

# If this environment variable is set, data paths use it as the root instead.
# Example: ARR_PIPELINE_HOME=/tmp/test_run arr-pipeline run
ENV_HOME = "ARR_PIPELINE_HOME"


@dataclass(frozen=True)
class Settings:
    """All pipeline paths. Only `root` is stored; every other path is built from it.

    frozen=True means the paths cannot be changed after the object is created.
    """

    root: Path

    # -----------------------------------------------------------------------
    # BLOCK 02: Constructors
    # -----------------------------------------------------------------------
    @classmethod
    def from_env(cls) -> "Settings":
        """Use $ARR_PIPELINE_HOME if it is set, otherwise the repository root."""
        home = os.environ.get(ENV_HOME)
        root = Path(home) if home else REPO_ROOT
        return cls(root=root.resolve())

    # -----------------------------------------------------------------------
    # BLOCK 03: Data lake paths
    # -----------------------------------------------------------------------
    @property
    def sources_config_path(self) -> Path:
        """Location of the source configuration registry."""
        return REPO_ROOT / "configs" / "sources.yaml"

    @property
    def data_dir(self) -> Path:
        return self.root / "data"

    @property
    def inbox_dir(self) -> Path:
        """Where new files arrive. The sample input files are committed here."""
        return self.data_dir / "inbox"

    @property
    def landing_dir(self) -> Path:
        """A read-only copy of every file we received, exactly as it arrived."""
        return self.data_dir / "landing"

    @property
    def bronze_dir(self) -> Path:
        """Raw records stored as Parquet, one folder per source."""
        return self.data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        """Cleaned records stored as Parquet (used in a later phase)."""
        return self.data_dir / "silver"

    @property
    def staging_dir(self) -> Path:
        """Temporary folder: files are written here first, then moved into place."""
        return self.data_dir / "_staging"

    # -----------------------------------------------------------------------
    # BLOCK 04: Warehouse paths
    # -----------------------------------------------------------------------
    @property
    def warehouse_dir(self) -> Path:
        return self.root / "warehouse"

    @property
    def warehouse_path(self) -> Path:
        """The DuckDB database file used while the pipeline runs."""
        return self.warehouse_dir / "arr_warehouse.duckdb"

    # -----------------------------------------------------------------------
    # BLOCK 05: Code paths (always from REPO_ROOT, never from `root`)
    # -----------------------------------------------------------------------
    @property
    def ddl_dir(self) -> Path:
        """SQL files that create the warehouse tables."""
        return REPO_ROOT / "sql" / "ddl"

    # -----------------------------------------------------------------------
    # BLOCK 06: Output paths (final deliverables, committed to git)
    # -----------------------------------------------------------------------
    @property
    def outputs_dir(self) -> Path:
        return self.root / "outputs"

    @property
    def tables_export_dir(self) -> Path:
        """One CSV file per warehouse table."""
        return self.outputs_dir / "tables"

    @property
    def embeddings_dir(self) -> Path:
        """Saved article embeddings (used in a later phase)."""
        return self.outputs_dir / "embeddings"

    # -----------------------------------------------------------------------
    # BLOCK 07: Helpers
    # -----------------------------------------------------------------------
    def all_runtime_dirs(self) -> tuple[Path, ...]:
        """Folders the runner creates at startup. Settings itself never creates them."""
        return (
            self.inbox_dir,
            self.landing_dir,
            self.bronze_dir,
            self.silver_dir,
            self.staging_dir,
            self.warehouse_dir,
            self.tables_export_dir,
            self.embeddings_dir,
        )
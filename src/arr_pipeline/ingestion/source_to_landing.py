"""
Source to Landing ingestion.

Coordinate file registration, validation, archival and auditing
using shared pipeline utilities.
"""

import logging
from pathlib import Path

from arr_pipeline.settings import Settings
from arr_pipeline.common import audit
from arr_pipeline.common.utils import validate_file, archive_file

logger = logging.getLogger(__name__)


def land_file(
        con,
        settings: Settings,
        source: dict,
        file_path: Path,
        run_id: str
) -> dict:
    """Register and archive an incoming source delivery."""

    # Register the file and check its previous processing status.
    batch = audit.register_batch(con, source, file_path.name, run_id)
    batch_id = batch["batch_id"]

    if batch["status"] in ("COMMITTED", "QUARANTINED"):
        logger.info("Skipping %s: %s", file_path.name, batch["status"])
        return batch

    try:
        # Reuse the registered archive during recovery.
        if batch["landing_path"]:
            landing_path = Path(batch["landing_path"])

            if not landing_path.is_file():
                raise FileNotFoundError(f"Archive missing: {landing_path}")

        else:
            # Validate and archive the incoming file.
            validate_file(file_path, source["source"]["file_pattern"])

            landing_dir = settings.root / source["landing"]["path"]

            landing_path = archive_file(
                file_path, landing_dir, batch_id
            )

        # Persist the archived file location for lineage.
        audit.record_landing(con, batch_id, str(landing_path))

        batch["landing_path"] = str(landing_path)

        logger.info("Landing successful: %s", landing_path)

        return batch

    except Exception as exc:
        # Record failures to support recovery during subsequent runs.
        audit.finish_batch(
            con, batch_id, run_id,
            status="FAILED",
            error=str(exc)
        )
        raise

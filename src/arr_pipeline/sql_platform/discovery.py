"""
Discover analyst SQL workloads from today's inbox partition.

Match SQL and YAML files using their submission ID.
"""

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo


# ---------------------------------------------------------------------------
# BLOCK 01: Discover and pair workload submissions
# ---------------------------------------------------------------------------
def discover_submissions(inbox_root: Path) -> list[dict]:
    """Discover SQL and YAML submissions for the current business date."""

    # Determine today's date in the business timezone.
    submission_date = datetime.now(ZoneInfo("Asia/Kolkata")).date()

    # Resolve today's workload directory.
    inbox_path = inbox_root / f"dt={submission_date}"

    # Discover SQL and YAML files using the submission ID.
    sql_files = {
        path.stem: path
        for path in (inbox_path / "sql").glob("*.sql")
        if path.is_file()
    }

    config_files = {
        path.stem: path
        for path in (inbox_path / "config").glob("*.yaml")
        if path.is_file()
    }

    # Collect all submission IDs, including incomplete submissions.
    submission_ids = sorted(set(sql_files) | set(config_files))

    submissions = []

    # Match each SQL file with its corresponding YAML file.
    for submission_id in submission_ids:

        sql_path = sql_files.get(submission_id)
        config_path = config_files.get(submission_id)

        submissions.append({
            "submission_id": submission_id,
            "submission_date": submission_date,
            "sql_file_path": sql_path,
            "config_file_path": config_path,
            "status": "READY" if sql_path and config_path else "INCOMPLETE"
        })

    return submissions
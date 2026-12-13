"""Generate unique identifiers for pipeline executions and batches."""

from uuid import uuid4


def new_run_id() -> str:
    """Identify a pipeline execution."""
    return uuid4().hex


def new_batch_id() -> str:
    """Identify a newly registered source delivery."""
    return uuid4().hex
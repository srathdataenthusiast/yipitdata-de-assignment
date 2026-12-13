"""Command-line entry point.

Usage examples:
    arr-pipeline run                                   # process everything in data/inbox
    arr-pipeline run --stop-after ingest               # only load files into bronze
    arr-pipeline ingest --source tech_news --file new_batch.csv
    arr-pipeline status                                # show what has been loaded

This file only reads the command, prepares logging and settings, and calls
the runner. All pipeline work happens in orchestration/runner.py.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from arr_pipeline import runner
from arr_pipeline.settings import Settings
from arr_pipeline.common.source_config import load_sources, get_enabled_sources

# Stages that `--stop-after` accepts. More are added as later phases are built.
KNOWN_STAGES = ["ingest"]


# ---------------------------------------------------------------------------
# BLOCK 01: Logging
# ---------------------------------------------------------------------------
def setup_logging(verbose: bool) -> None:
    """Decide how log messages look. Only the entry point does this, never library code."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )


# ---------------------------------------------------------------------------
# BLOCK 02: Command definitions
# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    """Describe the commands and their options."""
    parser = argparse.ArgumentParser(
        prog="arr-pipeline",
        description="Turn tech-news articles into company ARR observations.",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="show debug logs")
    commands = parser.add_subparsers(dest="command", required=True)

    # run: process all files waiting in the inbox
    run_cmd = commands.add_parser("run", help="process every file in data/inbox")
    run_cmd.add_argument("--stop-after", choices=KNOWN_STAGES,
                         help="stop after this stage (e.g. 'ingest')")

    # ingest: load one specific file into bronze
    ingest_cmd = commands.add_parser("ingest", help="load one file into bronze")
    ingest_cmd.add_argument("--source", required=True,
                            help="Source name registered in sources.yaml")
    ingest_cmd.add_argument("--file", required=True, type=Path)

    # status: show what has been loaded so far
    commands.add_parser("status", help="show loaded batches and record counts")

    # Added in later phases: backfill, search, export
    return parser


# ---------------------------------------------------------------------------
# BLOCK 03: Command handlers (each one calls the runner)
# ---------------------------------------------------------------------------
def handle_run(args: argparse.Namespace, settings: Settings) -> int:
    summary = runner.run_pipeline(settings, deliveries=None, stop_after=args.stop_after)
    return print_summary(summary)


def handle_ingest(args: argparse.Namespace, settings: Settings) -> int:

    # Retrieve active source names from the configuration registry.
    sources = load_sources(settings.sources_config_path)
    enabled_sources = get_enabled_sources(sources)
    source_names = [source["source_name"] for source in enabled_sources]

    # Reject unknown or disabled sources.
    if args.source not in source_names:
        print(f"Unknown or disabled source: {args.source}", file=sys.stderr)
        return 1

    # Ensure the explicitly supplied input is a valid file.
    if not args.file.is_file():
        print(f"File not found: {args.file}", file=sys.stderr)
        return 1

    delivery = runner.Delivery(
        source=args.source,
        path=args.file.resolve()
    )

    summary = runner.run_pipeline(
        settings,
        deliveries=[delivery],
        stop_after="ingest"
    )

    return print_summary(summary)


def handle_status(args: argparse.Namespace, settings: Settings) -> int:
    print(runner.pipeline_status(settings))
    return 0


def print_summary(summary: runner.RunSummary) -> int:
    """Print the run result and turn it into an exit code (0 = success, 1 = failure)."""
    print(f"Run {summary.run_id}: {summary.status}")
    for stage, result in summary.stage_results.items():
        print(f"  {stage}: {result}")
    if summary.error:
        print(f"  error: {summary.error}", file=sys.stderr)
    return 0 if summary.status == "SUCCEEDED" else 1


# ---------------------------------------------------------------------------
# BLOCK 04: Main
# ---------------------------------------------------------------------------
HANDLERS = {
    "run": handle_run,
    "ingest": handle_ingest,
    "status": handle_status,
}


def main(argv: list[str] | None = None) -> int:
    """Read the command, prepare logging and settings, run the matching handler."""
    args = build_parser().parse_args(argv)
    setup_logging(args.verbose)
    settings = Settings.from_env()
    handler = HANDLERS[args.command]
    return handler(args, settings)


if __name__ == "__main__":
    raise SystemExit(main())
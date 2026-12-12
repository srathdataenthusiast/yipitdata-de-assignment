"""
Source Data Ingestion Module
----------------------------
Responsible for reading raw source files and making
their contents available to downstream processing.

Responsibilities:
    - Read CSV and JSON source files.
    - Handle file access and parsing errors.
    - Preserve source data during ingestion.
    - Provide ingestion-level logging.

Data cleaning, enrichment and business transformations
should remain outside this module.
"""


def read_csv(file_path):
    """
    Read a CSV source file.

    Args:
        file_path: Path to the source CSV file.

    Returns:
        Raw tabular data.

    Raises:
        FileNotFoundError: Source file does not exist.
        ValueError: Source file cannot be parsed.
    """

    # TODO: Validate the source file path.

    # TODO: Read the CSV file.

    # TODO: Handle file access and parsing exceptions.

    # TODO: Log ingestion status.

    # TODO: Return the source data.

    pass


def read_json(file_path):
    """
    Read a JSON source file.

    Args:
        file_path: Path to the source JSON file.

    Returns:
        Raw JSON data.

    Raises:
        FileNotFoundError: Source file does not exist.
        ValueError: Source file cannot be parsed.
    """

    # TODO: Validate the source file path.

    # TODO: Read and deserialize the JSON file.

    # TODO: Handle file access and parsing exceptions.

    # TODO: Log ingestion status.

    # TODO: Return the source data.

    pass
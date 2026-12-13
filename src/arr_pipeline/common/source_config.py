"""
Metadata-Driven Source Configuration
------------------------------------

Loads and validates source-to-target mappings defined in sources.yaml.

Responsibilities:
    - Load registered vendors and source datasets.
    - Retrieve source paths, file formats and reader options.
    - Retrieve Landing and Bronze destination configurations.
    - Validate source registrations and schema contracts.
    - Filter enabled sources and determine processing priority.

Design Purpose:
    Decouple source-specific configurations from the ingestion logic.
    New vendors and datasets using supported formats can be onboarded
    through YAML configuration without modifying the ingestion engine.

This module manages configuration metadata only. Physical file discovery,
file reading, data validation and persistence are handled by the
respective pipeline components.
"""

from pathlib import Path
import yaml


def load_sources(config_path: Path) -> list[dict]:
    """ Load  registered source configuration from YAML.
        config_path: Path to the source registry YAML file.
        return List of registered source configurations.
        """

    # Read the source registry and convert YAML into Python objects.

    with config_path.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    # Ensure the configuration contains a valid top-level mapping.
    if not isinstance(config, dict):
        raise ValueError("Invalid source configuration")

    # Extract registered sources containing source-to-target mappings.
    sources = config.get("sources")

    # Validate the registry structure before passing it to the ingestion engine.
    if not isinstance(sources, list):
        raise ValueError("Expected a list of source configurations")

    # Validate all sources regitration before returning the configuration
    validate_sources(sources)

    return sources


def validate_sources(sources: list[dict]) -> None:
    """Validate source-to-target configurations before ingestion begins."""

    # Mandatory attributes for every source registration.
    required_fields = {
        "source_id", "source_name", "vendor",
        "enabled", "priority", "source",
        "landing", "target", "contract"
    }

    # Mandatory attributes within each nested configuration section.
    required_sections = {
        "source": {"path", "format", "file_pattern", "reader_options"},
        "landing": {"path"},
        "target": {"path", "format", "write_mode", "partition_by"},
        "contract": {
            "schema_version", "feed_type",
            "business_key", "required_fields"
        }
    }

    # Track registered identities and destinations to prevent conflicts.
    source_ids = set()
    source_names = set()
    target_paths = set()

    for source in sources:

        # Ensure each source registration is a valid mapping.
        if not isinstance(source, dict):
            raise ValueError("Source registration must be a dictionary")

        source_name = source.get("source_name", "UNKNOWN")

        # Validate mandatory top-level configuration fields.
        missing = required_fields - source.keys()

        if missing:
            raise ValueError(f"{source_name}: Missing fields: {missing}")

        # Validate source identities before checking uniqueness.
        for field in ("source_id", "source_name"):
            if not isinstance(source[field], str) or not source[field].strip():
                raise ValueError(f"{source_name}: Invalid {field}")

        # Prevent duplicate source registrations.
        if source["source_id"] in source_ids:
            raise ValueError(f"{source_name}: Duplicate source ID")

        if source["source_name"] in source_names:
            raise ValueError(f"{source_name}: Duplicate source name")

        # Validate source activation and processing priority.
        if not isinstance(source["enabled"], bool):
            raise ValueError(f"{source_name}: enabled must be a Boolean")

        if type(source["priority"]) is not int:
            raise ValueError(f"{source_name}: priority must be an integer")

        # Validate mandatory attributes within nested sections.
        for section, fields in required_sections.items():

            if not isinstance(source[section], dict):
                raise ValueError(f"{source_name}: Invalid {section} section")

            missing = fields - source[section].keys()

            if missing:
                raise ValueError(
                    f"{source_name}: Missing {section} fields: {missing}"
                )

        # Extract nested configurations for further validation.
        source_config = source["source"]
        target_config = source["target"]
        contract = source["contract"]

        # Reject unsupported formats and ingestion strategies.
        if source_config["format"] not in ("csv", "json"):
            raise ValueError(f"{source_name}: Unsupported source format")

        if target_config["format"] != "parquet":
            raise ValueError(f"{source_name}: Unsupported target format")

        if target_config["write_mode"] != "append":
            raise ValueError(f"{source_name}: Unsupported write mode")

        if contract["feed_type"] not in ("snapshot", "incremental"):
            raise ValueError(f"{source_name}: Unsupported feed type")

        # Validate configured business keys and mandatory source fields.
        for field in ("business_key", "required_fields"):
            values = contract[field]

            if not isinstance(values, list) or not values:
                raise ValueError(f"{source_name}: Invalid {field}")

            if not all(isinstance(value, str) and value.strip()
                       for value in values):
                raise ValueError(f"{source_name}: Invalid values in {field}")

        # Business key columns must exist in the source schema contract.
        if not set(contract["business_key"]).issubset(
            contract["required_fields"]
        ):
            raise ValueError(f"{source_name}: Invalid business key fields")

        # Validate paths relative to the pipeline runtime root.
        for section in ("source", "landing", "target"):
            value = source[section]["path"]

            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{source_name}: Invalid {section} path")

            path = Path(value)

            if path.is_absolute() or ".." in path.parts:
                raise ValueError(f"{source_name}: Invalid relative path")

        # Prevent multiple sources from sharing a Bronze destination.
        target_path = Path(target_config["path"])

        if target_path in target_paths:
            raise ValueError(f"{source_name}: Duplicate target path")

        # Register successfully validated identities and destinations.
        source_ids.add(source["source_id"])
        source_names.add(source["source_name"])
        target_paths.add(target_path)


def get_enabled_sources(sources: list[dict]) -> list[dict]:
    """
    Retrieve active source registrations in their configured execution order.

    Allows sources to be enabled or disabled through YAML without
    modifying the ingestion logic. Processing priority determines
    the order in which registered sources are ingested.
    """

    enabled_sources = []

    # Select only active sources eligible for the current ingestion run.
    for source in sources:
        if source["enabled"] is True:
            enabled_sources.append(source)

    # Sort sources by ascending priority to maintain execution order
    # and support dependencies between source datasets.
    enabled_sources.sort(key=lambda source: source["priority"])

    return enabled_sources

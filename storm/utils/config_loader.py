"""
Config loader utility for the Storm topology.

Reads a YAML configuration file and returns a plain dict.  All paths
that consume external configuration should call ``load_config()`` once
at startup and pass the result through the object graph.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import yaml

logger = logging.getLogger(__name__)


def load_config(path: str | Path) -> dict[str, Any]:
    """Load a YAML configuration file and return it as a dict.

    Args:
        path: Filesystem path to the YAML file (absolute or relative to cwd).

    Returns:
        Parsed configuration as a nested dict.

    Raises:
        FileNotFoundError: If the file does not exist.
        yaml.YAMLError: If the file is not valid YAML.
    """
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path.resolve()}")

    logger.info("Loading configuration from %s", config_path.resolve())
    with config_path.open("r", encoding="utf-8") as fh:
        config: dict[str, Any] = yaml.safe_load(fh) or {}

    logger.debug("Config keys loaded: %s", list(config.keys()))
    return config

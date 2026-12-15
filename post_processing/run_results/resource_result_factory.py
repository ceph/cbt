"""
Factory for discovering and creating all available resource result parsers.

This module provides functionality to automatically discover and instantiate
all available resource monitoring parsers (FIO, Collectl, etc.) for a given
benchmark output file.
"""

from logging import Logger, getLogger
from pathlib import Path
from typing import Callable

from post_processing.run_results.resource_result import ResourceResult
from post_processing.run_results.resources.collectl_resource import CollectlResource
from post_processing.run_results.resources.fio_resource import FIOResource
from post_processing.run_results.resources.top_resource import TopResource

log: Logger = getLogger("cbt.formatter")


def get_all_resources(
    file_path: Path, create_embedded_resource: Callable[[Path], ResourceResult] = FIOResource
) -> list[ResourceResult]:
    """
    Discover and instantiate all available resource parsers for a benchmark file.

    This function attempts to create resource parsers for all available monitoring
    sources. It will try the resource data embedded in the benchmark output and
    Collectl/top (separate monitoring files) if available.

    Args:
        file_path: Path to the benchmark output file (e.g., json_output.0)
        create_embedded_resource: Parser for the resource data in the benchmark output itself

    Returns:
        List of ResourceResult instances for all available sources.
        Returns empty list if no sources are available.
    """
    resources: list[ResourceResult] = []

    try:
        embedded_resource = create_embedded_resource(file_path)
        resources.append(embedded_resource)
        log.debug("Added %s resource for %s", embedded_resource.source, file_path)
    except Exception as e:
        log.warning("Could not create embedded resource for %s: %s", file_path, e)

    # Check for collectl data
    collectl_dir = file_path.parent / "collectl"
    if collectl_dir.exists() and collectl_dir.is_dir():
        try:
            collectl_resource = CollectlResource(file_path)
            resources.append(collectl_resource)
            log.debug("Added Collectl resource for %s", file_path)
        except Exception as e:
            log.warning("Could not create Collectl resource for %s: %s", file_path, e)

    # Check for top monitoring data
    top_dir = file_path.parent / "top"
    if top_dir.exists() and top_dir.is_dir():
        try:
            top_resource = TopResource(file_path)
            resources.append(top_resource)
            log.debug("Added Top resource for %s", file_path)
        except Exception as e:
            log.warning("Could not create Top resource for %s: %s", file_path, e)

    if not resources:
        log.error("No resource parsers available for %s", file_path)

    return resources


# Made with Bob

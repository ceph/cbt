"""
Read the phases of an elbencho --jsonfile results file
"""

import json
from pathlib import Path
from typing import Any

DATA_PHASE_TYPES: frozenset[str] = frozenset({"WRITE", "READ"})


def read_data_phases(file_path: Path) -> list[dict[str, Any]]:
    """
    Return the WRITE and READ phases of an elbencho --jsonfile results file, in run order.

    Raises:
        ValueError: If a line is not a JSON object or the file has no data phase
    """
    data_phases: list[dict[str, Any]] = []
    with open(file_path, encoding="utf8") as file:
        for line_number, line in enumerate(file, start=1):
            if not line.strip():
                continue
            try:
                phase: Any = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"Line {line_number} of elbencho results {file_path} is not JSON") from error
            if not isinstance(phase, dict):
                raise ValueError(f"Line {line_number} of elbencho results {file_path} is not a JSON object")
            if phase.get("phase_type") in DATA_PHASE_TYPES:
                data_phases.append(phase)

    if not data_phases:
        raise ValueError(f"Found no WRITE or READ phase in elbencho results {file_path}")
    return data_phases


def require_key(section: dict[str, Any], key: str, file_path: Path) -> Any:
    """Return section[key], raising ValueError naming the key and file if it is missing"""
    if key not in section:
        raise ValueError(f"Missing '{key}' in elbencho results {file_path}")
    return section[key]


def require_section(section: dict[str, Any], key: str, file_path: Path) -> dict[str, Any]:
    """Return the JSON object at section[key]"""
    value: Any = require_key(section, key, file_path)
    if not isinstance(value, dict):
        raise ValueError(f"'{key}' is not a JSON object in elbencho results {file_path}")
    return value


def require_float(section: dict[str, Any], key: str, file_path: Path) -> float:
    """Return section[key] as a float; elbencho writes every number as a string"""
    return to_float(require_key(section, key, file_path), key, file_path)


def require_int(section: dict[str, Any], key: str, file_path: Path) -> int:
    """Return section[key] as an int; elbencho writes every number as a string"""
    value: Any = require_key(section, key, file_path)
    try:
        return int(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Invalid '{key}' value {value!r} in elbencho results {file_path}") from error


def to_float(value: Any, key: str, file_path: Path) -> float:
    """Convert value to a float, raising ValueError naming the key and file"""
    try:
        return float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Invalid '{key}' value {value!r} in elbencho results {file_path}") from error

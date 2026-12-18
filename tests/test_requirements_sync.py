"""
Check that requirements.txt (used by teuthology) lists the same packages as the
runtime dependencies declared in pyproject.toml, which is the source of truth.
"""

import re
import sys
import unittest
from pathlib import Path

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib  # type: ignore[import-not-found,unused-ignore]

REPO_ROOT = Path(__file__).resolve().parent.parent
_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*")


def _normalise(requirement: str) -> str:
    """Return the PEP 503 normalised package name from a requirement string"""
    match = _NAME_PATTERN.match(requirement.strip())
    if match is None:
        raise ValueError(f"Cannot parse requirement: '{requirement}'")
    return re.sub(r"[-_.]+", "-", match.group(0)).lower()


def _pyproject_dependencies() -> set[str]:
    with open(REPO_ROOT / "pyproject.toml", "rb") as pyproject:
        data = tomllib.load(pyproject)
    return {_normalise(dependency) for dependency in data["project"]["dependencies"]}


def _requirements_txt_packages() -> set[str]:
    packages: set[str] = set()
    for line in (REPO_ROOT / "requirements.txt").read_text().splitlines():
        line = line.split("#", 1)[0].strip()
        if line and not line.startswith("-"):
            packages.add(_normalise(line))
    return packages


class TestRequirementsSync(unittest.TestCase):
    """requirements.txt must not drift from pyproject.toml"""

    def test_normalise_strips_specifiers_and_case(self) -> None:
        """Version specifiers are dropped and names are lower-cased with '-' separators"""
        self.assertEqual(_normalise("Typing_Extensions>=4.0"), "typing-extensions", "Name was not normalised")
        self.assertEqual(_normalise("pyyaml"), "pyyaml", "Bare name should be unchanged")

    def test_normalise_rejects_garbage(self) -> None:
        """A string with no package name raises ValueError"""
        with self.assertRaises(ValueError):
            _normalise(">=1.0")

    def test_requirements_txt_matches_pyproject_dependencies(self) -> None:
        """requirements.txt and [project.dependencies] list the same set of packages"""
        expected = _pyproject_dependencies()
        actual = _requirements_txt_packages()

        self.assertEqual(
            actual,
            expected,
            f"requirements.txt differs from pyproject.toml: "
            f"only in requirements.txt={sorted(actual - expected)}, "
            f"only in pyproject.toml={sorted(expected - actual)}",
        )


if __name__ == "__main__":
    unittest.main()

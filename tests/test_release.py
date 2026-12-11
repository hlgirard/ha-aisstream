"""Release consistency checks."""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).parent.parent


def test_versions_match() -> None:
    """The card version (from package.json) must match the integration's."""
    manifest = json.loads((ROOT / "custom_components/aisstream/manifest.json").read_text())
    package = json.loads((ROOT / "frontend/package.json").read_text())
    assert package["version"] == manifest["version"]


def test_homeassistant_meets_minimum() -> None:
    """Tests must run against at least the Home Assistant version hacs.json requires."""
    from awesomeversion import AwesomeVersion
    from homeassistant.const import __version__ as ha_version

    minimum = json.loads((ROOT / "hacs.json").read_text())["homeassistant"]
    assert AwesomeVersion(ha_version) >= AwesomeVersion(minimum), (
        f"Testing against Home Assistant {ha_version}, but hacs.json requires {minimum}. "
        "Run the tests with `uv run pytest`."
    )

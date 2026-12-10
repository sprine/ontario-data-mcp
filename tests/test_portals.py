"""Tests for the portal registry."""
from __future__ import annotations

import enum
import json

from ontario_data.portals import PORTALS, PortalType


class TestPortalTypeStringBehaviour:
    """B10: PortalType must behave like the StrEnum it replaced, on Python 3.10 too."""

    def test_not_a_strenum(self):
        # enum.StrEnum does not exist on Python 3.10, which requires-python allows.
        str_enum = getattr(enum, "StrEnum", None)
        assert str_enum is None or not issubclass(PortalType, str_enum)

    def test_is_a_str(self):
        assert isinstance(PortalType.CKAN, str)
        assert PortalType.CKAN == "ckan"
        assert PortalType.ARCGIS_HUB == "arcgis_hub"
        assert PortalType.CKAN.upper() == "CKAN"
        assert {"ckan": 1}[PortalType.CKAN] == 1

    def test_str_and_format_give_the_value(self):
        assert str(PortalType.CKAN) == "ckan"
        assert f"{PortalType.ARCGIS_HUB}" == "arcgis_hub"
        assert format(PortalType.CKAN) == "ckan"
        assert format(PortalType.CKAN, ">6") == "  ckan"

    def test_lookup_by_value(self):
        assert PortalType("ckan") is PortalType.CKAN
        assert PortalType("arcgis_hub") is PortalType.ARCGIS_HUB

    def test_json_serialisation(self):
        assert json.dumps({"t": PortalType.CKAN}) == '{"t": "ckan"}'

    def test_registry_uses_the_enum(self):
        assert {str(c.portal_type) for c in PORTALS.values()} == {"ckan", "arcgis_hub"}

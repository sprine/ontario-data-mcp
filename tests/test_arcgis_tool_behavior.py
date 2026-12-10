"""Tests for tool behavior with ArcGIS Hub portals."""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from ontario_data.portals import PORTALS


class TestSqlQueryArcGIS:
    @pytest.mark.asyncio
    async def test_returns_not_available(self, make_portal_context):
        from ontario_data.tools.querying import sql_query

        ottawa_client = AsyncMock()
        ctx = make_portal_context(portal_clients={"ottawa": ottawa_client})
        result = await sql_query(sql="SELECT 1", portal="ottawa", ctx=ctx)

        assert "**Not available:**" in result
        assert "download_resource" in result
        ottawa_client.datastore_sql.assert_not_called()


class TestQueryResourceArcGIS:
    @pytest.mark.asyncio
    async def test_returns_not_available(self, make_portal_context):
        from ontario_data.tools.querying import query_resource

        ottawa_client = AsyncMock()
        ctx = make_portal_context(portal_clients={"ottawa": ottawa_client})
        result = await query_resource(resource_id="ottawa:abc123_0", ctx=ctx)

        assert "**Not available:**" in result
        assert "download_resource" in result


class TestPreviewDataArcGIS:
    @pytest.mark.asyncio
    async def test_returns_not_available(self, make_portal_context):
        from ontario_data.tools.querying import preview_data

        ottawa_client = AsyncMock()
        ctx = make_portal_context(portal_clients={"ottawa": ottawa_client})
        result = await preview_data(resource_id="ottawa:abc123_0", ctx=ctx)

        assert "**Not available:**" in result
        assert "download_resource" in result


class TestGetResourceSchemaArcGIS:
    @pytest.mark.asyncio
    async def test_returns_not_available(self, make_portal_context):
        """The tool declares an output schema, so it must return a ToolResult
        with structured content — a bare string made FastMCP fail the call."""
        from fastmcp.tools.tool import ToolResult

        from ontario_data.tools.metadata import get_resource_schema

        ottawa_client = AsyncMock()
        ctx = make_portal_context(portal_clients={"ottawa": ottawa_client})
        result = await get_resource_schema(resource_id="ottawa:abc123_0", ctx=ctx)

        assert isinstance(result, ToolResult)
        text = result.content[0].text
        assert "**Not available:**" in text
        assert "download_resource(resource_id='ottawa:abc123_0')" in text
        assert result.structured_content["resource_id"] == "abc123_0"
        assert result.structured_content["datastore_active"] is False
        assert "download_resource" in result.structured_content["hint"]
        ottawa_client.resource_show.assert_not_called()

    @pytest.mark.asyncio
    async def test_unprefixed_id_resolving_to_arcgis(self, make_portal_context):
        """A bare ID found on an ArcGIS portal takes the same path instead of
        falling into CKAN-only datastore calls."""
        from fastmcp.tools.tool import ToolResult

        from ontario_data.ckan_client import CKANError
        from ontario_data.tools.metadata import get_resource_schema

        def ckan_miss():
            client = AsyncMock()
            client.resource_show.side_effect = CKANError("Not found")
            return client

        ottawa_client = AsyncMock()
        ottawa_client.resource_show.return_value = {"id": "abc123_0", "datastore_active": False}
        # No spec on purpose: the real ArcGIS client has no datastore_search.
        del ottawa_client.datastore_search
        ctx = make_portal_context(portal_clients={
            "ontario": ckan_miss(), "toronto": ckan_miss(), "ottawa": ottawa_client,
        })
        result = await get_resource_schema(resource_id="abc123_0", ctx=ctx)

        assert isinstance(result, ToolResult)
        assert "**Not available:**" in result.content[0].text
        assert "ottawa:abc123_0" in result.content[0].text
        assert result.structured_content["resource_id"] == "abc123_0"
        assert result.structured_content["datastore_active"] is False

    @pytest.mark.asyncio
    async def test_structured_content_satisfies_output_schema(self, make_portal_context):
        import jsonschema

        from ontario_data.tools.metadata import (
            _RESOURCE_SCHEMA_OUTPUT_SCHEMA,
            get_resource_schema,
        )

        ctx = make_portal_context(portal_clients={"ottawa": AsyncMock()})
        result = await get_resource_schema(resource_id="ottawa:abc123_0", ctx=ctx)
        jsonschema.validate(result.structured_content, _RESOURCE_SCHEMA_OUTPUT_SCHEMA)


class TestLoadGeodataArcGIS:
    @pytest.mark.asyncio
    async def test_returns_not_available(self, make_portal_context):
        from ontario_data.tools.geospatial import load_geodata

        ottawa_client = AsyncMock()
        ctx = make_portal_context(portal_clients={"ottawa": ottawa_client})
        result = await load_geodata(resource_id="ottawa:abc123_0", ctx=ctx)

        assert "**Not available:**" in result
        assert "download_resource" in result

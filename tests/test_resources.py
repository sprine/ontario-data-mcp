"""Tests for MCP resources (ontario://...)."""
from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from ontario_data.cache import CacheManager, quote_identifier
from ontario_data.portals import PORTALS


@pytest.fixture
def cache(tmp_path):
    c = CacheManager(db_path=str(tmp_path / "test.duckdb"))
    c.initialize()
    return c


def make_ctx(cache: CacheManager):
    ctx = MagicMock()
    ctx.lifespan_context = {
        "cache": cache,
        "http_client": MagicMock(),
        "portal_configs": PORTALS,
        "portal_clients": {"ontario": AsyncMock()},
    }
    return ctx


class TestQuoteIdentifier:
    def test_plain(self):
        assert quote_identifier("ds_table") == '"ds_table"'

    def test_embedded_quote_is_doubled(self):
        assert quote_identifier('a"b') == '"a""b"'

    def test_non_string(self):
        assert quote_identifier(2020) == '"2020"'


class TestSchemaResource:
    @pytest.mark.asyncio
    async def test_cached_table_schema(self, cache):
        from ontario_data.resources import schema_resource

        cache.store_resource("r1", "ds1", "ds_schema_test", pd.DataFrame({"a": [1, 2], "b": ["x", "y"]}), "http://e")
        out = json.loads(await schema_resource("ds_schema_test", make_ctx(cache)))
        assert out["table_name"] == "ds_schema_test"
        assert [c["name"] for c in out["columns"]] == ["a", "b"]
        assert out["columns"][1]["sample_values"] == ["x", "y"]

    @pytest.mark.asyncio
    async def test_injection_in_table_name_drops_nothing(self, cache):
        """S2: the name used to be interpolated unescaped on the unsandboxed connection."""
        from ontario_data.resources import schema_resource

        cache.execute_sql('CREATE TABLE "x" (i INTEGER)')
        evil = '_cache_metadata"; DROP TABLE "x"; --'
        out = json.loads(await schema_resource(evil, make_ctx(cache)))
        assert "not found" in out["error"]
        assert cache.execute_sql("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'x'")[0][0] == 1

    @pytest.mark.asyncio
    async def test_internal_and_unknown_tables_not_exposed(self, cache):
        from ontario_data.resources import schema_resource

        cache.execute_sql('CREATE TABLE "orphan" (i INTEGER)')
        for name in ("_cache_metadata", "_dataset_metadata", "orphan", "nope"):
            out = json.loads(await schema_resource(name, make_ctx(cache)))
            assert "not found" in out["error"], name

    @pytest.mark.asyncio
    async def test_table_name_with_quote_is_handled(self, cache):
        from ontario_data.resources import schema_resource

        cache.execute_sql('CREATE TABLE "ds_we""ird" (a INTEGER)')
        cache.execute_sql(
            "INSERT INTO _cache_metadata (resource_id, table_name) VALUES ('r2', 'ds_we\"ird')"
        )
        out = json.loads(await schema_resource('ds_we"ird', make_ctx(cache)))
        assert [c["name"] for c in out["columns"]] == ["a"]

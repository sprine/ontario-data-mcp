"""Tests for MCP resources (ontario://...)."""
from __future__ import annotations

import json
from types import MappingProxyType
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


def _ctx_with_portal_dataset(cache, dataset: dict):
    ckan = AsyncMock()
    ckan.package_show.return_value = dataset
    ctx = make_ctx(cache)
    ctx.lifespan_context["portal_clients"] = {"ontario": ckan}
    return ctx, ckan


def _backdate(cache, dataset_id, hours):
    from datetime import timedelta

    from ontario_data.cache import utc_timestamp

    cache.execute_sql(
        "UPDATE _dataset_metadata SET cached_at = ? WHERE dataset_id = ?",
        [utc_timestamp() - timedelta(hours=hours), dataset_id],
    )


class TestDatasetMetadataFreshness:
    """I6: dataset metadata was cached once and then served forever."""

    V1 = MappingProxyType({"id": "ds-1", "name": "ds-1", "title": "Old title", "resources": []})
    V2 = MappingProxyType({"id": "ds-1", "name": "ds-1", "title": "New title", "resources": [{"id": "r-new"}]})

    async def test_get_dataset_info_overwrites_the_cached_copy(self, cache):
        from ontario_data.tools.metadata import get_dataset_info

        cache.store_dataset_metadata("ds-1", dict(self.V1), portal="ontario")
        ctx, _ = _ctx_with_portal_dataset(cache, dict(self.V2))

        await get_dataset_info(dataset_id="ontario:ds-1", ctx=ctx)

        assert cache.get_dataset_metadata("ds-1", portal="ontario")["title"] == "New title"

    async def test_get_dataset_info_resets_the_age(self, cache):
        from datetime import timedelta

        from ontario_data.tools.metadata import get_dataset_info

        cache.store_dataset_metadata("ds-1", dict(self.V1), portal="ontario")
        _backdate(cache, "ds-1", hours=100)
        ctx, _ = _ctx_with_portal_dataset(cache, dict(self.V2))

        await get_dataset_info(dataset_id="ontario:ds-1", ctx=ctx)

        assert cache.get_dataset_metadata("ds-1", max_age=timedelta(hours=1), portal="ontario")["title"] == "New title"

    async def test_resource_serves_a_recent_copy_without_fetching(self, cache):
        from ontario_data.resources import dataset_metadata

        cache.store_dataset_metadata("ds-1", dict(self.V1), portal="ontario")
        _backdate(cache, "ds-1", hours=23)
        ctx, ckan = _ctx_with_portal_dataset(cache, dict(self.V2))

        out = json.loads(await dataset_metadata("ontario:ds-1", ctx))

        assert out["title"] == "Old title"
        ckan.package_show.assert_not_called()

    async def test_resource_refetches_a_copy_older_than_24_hours(self, cache):
        from ontario_data.resources import dataset_metadata

        cache.store_dataset_metadata("ds-1", dict(self.V1), portal="ontario")
        _backdate(cache, "ds-1", hours=25)
        ctx, ckan = _ctx_with_portal_dataset(cache, dict(self.V2))

        out = json.loads(await dataset_metadata("ontario:ds-1", ctx))

        assert out["title"] == "New title"
        ckan.package_show.assert_awaited_once()
        # ... and the fresh copy replaces the old one.
        assert cache.get_dataset_metadata("ds-1", portal="ontario")["title"] == "New title"

    def test_max_age_boundaries(self, cache):
        from datetime import timedelta

        cache.store_dataset_metadata("ds-1", dict(self.V1), portal="ontario")
        assert cache.get_dataset_metadata("ds-1", max_age=timedelta(hours=24), portal="ontario") == dict(self.V1)
        _backdate(cache, "ds-1", hours=48)
        assert cache.get_dataset_metadata("ds-1", max_age=timedelta(hours=24), portal="ontario") is None
        assert cache.get_dataset_metadata("ds-1", portal="ontario") == dict(self.V1)  # no max_age: age ignored
        cache.execute_sql("UPDATE _dataset_metadata SET cached_at = NULL")
        assert cache.get_dataset_metadata("ds-1", max_age=timedelta(hours=24), portal="ontario") is None
        assert cache.get_dataset_metadata("missing", max_age=timedelta(hours=24), portal="ontario") is None


class TestDatasetMetadataKeyedByPortal:
    """Two portals can use the same dataset slug; neither may be served the other's metadata."""

    TORONTO = MappingProxyType({"id": "uuid-t", "name": "budget", "title": "Toronto budget", "resources": []})
    OTTAWA = MappingProxyType({"id": "uuid-o", "name": "budget", "title": "Ottawa budget", "resources": []})

    async def test_same_slug_on_two_portals_stays_separate(self, cache):
        from ontario_data.resources import dataset_metadata

        toronto, ottawa = AsyncMock(), AsyncMock()
        toronto.package_show.return_value = dict(self.TORONTO)
        ottawa.package_show.return_value = dict(self.OTTAWA)
        ctx = make_ctx(cache)
        ctx.lifespan_context["portal_clients"] = {"toronto": toronto, "ottawa": ottawa}

        first = json.loads(await dataset_metadata("toronto:budget", ctx))
        second = json.loads(await dataset_metadata("ottawa:budget", ctx))

        assert first["title"] == "Toronto budget"
        assert second["title"] == "Ottawa budget"
        ottawa.package_show.assert_awaited_once()
        assert cache.get_dataset_metadata("budget", portal="toronto")["title"] == "Toronto budget"
        assert cache.get_dataset_metadata("budget", portal="ottawa")["title"] == "Ottawa budget"

    def test_bare_lookup_is_served_only_when_one_portal_matches(self, cache):
        cache.store_dataset_metadata("budget", dict(self.TORONTO), portal="toronto")
        assert cache.get_dataset_metadata("budget", portal=None)["title"] == "Toronto budget"

        cache.store_dataset_metadata("budget", dict(self.OTTAWA), portal="ottawa")
        assert cache.get_dataset_metadata("budget", portal=None) is None

    def test_cache_without_portal_column_is_rebuilt(self, tmp_path):
        import duckdb

        path = str(tmp_path / "old.duckdb")
        with duckdb.connect(path) as conn:
            conn.execute(
                "CREATE TABLE _dataset_metadata (dataset_id VARCHAR PRIMARY KEY, metadata JSON, cached_at TIMESTAMP)"
            )
            conn.execute("INSERT INTO _dataset_metadata VALUES ('budget', '{\"title\": \"old\"}', now())")

        cache = CacheManager(db_path=path)
        cache.initialize()

        assert cache.get_dataset_metadata("budget", portal=None) is None
        cache.store_dataset_metadata("budget", dict(self.TORONTO), portal="toronto")
        assert cache.get_dataset_metadata("budget", portal="toronto")["title"] == "Toronto budget"
        # Initializing again keeps the rebuilt table and its rows.
        cache.initialize()
        assert cache.get_dataset_metadata("budget", portal="toronto")["title"] == "Toronto budget"

"""I1: blocking work (DuckDB, pandas/geopandas parsing, validate) must run
off the event loop, or one slow query stalls every other request."""
from __future__ import annotations

import asyncio
import threading
import time
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from ontario_data.cache import CacheManager
from ontario_data.portals import PORTALS


@pytest.fixture
def cache(tmp_path):
    mgr = CacheManager(str(tmp_path / "loop.duckdb"))
    mgr.initialize()
    mgr.store_resource(
        "r1", "ds1", "ds_people_r1",
        pd.DataFrame({"name": ["a", "b"], "age": [1, 2], "geometry_wkt": ["POINT (-79 43)", None]}),
        "http://example.com/r1.csv",
    )
    return mgr


def _ctx(cache, client=None):
    ctx = MagicMock()
    ctx.lifespan_context = {
        "cache": cache,
        "http_client": MagicMock(),
        "portal_configs": PORTALS,
        "portal_clients": {"ontario": client or AsyncMock()},
    }
    ctx.report_progress = AsyncMock()
    return ctx


class _ThreadSpy:
    """Wraps a callable and records which threads ran it."""

    def __init__(self, fn):
        self.fn = fn
        self.threads: list[threading.Thread] = []

    def __call__(self, *args, **kwargs):
        self.threads.append(threading.current_thread())
        return self.fn(*args, **kwargs)

    def assert_off_loop(self):
        assert self.threads, "the wrapped function was never called"
        assert threading.main_thread() not in self.threads


def _spy(monkeypatch, obj, name) -> _ThreadSpy:
    spy = _ThreadSpy(getattr(obj, name))
    monkeypatch.setattr(obj, name, spy)
    return spy


class TestDuckDBRunsOffTheLoop:
    async def test_query_cached(self, cache, monkeypatch):
        from ontario_data.tools.querying import query_cached

        spies = [_spy(monkeypatch, cache, n) for n in ("query_with_meta", "execute_sql", "get_tables_metadata")]
        result = await query_cached(sql='SELECT * FROM "ds_people_r1" WHERE age > 100', ctx=_ctx(cache))

        assert result.structured_content["rows"] == []
        for spy in spies:  # the query, the zero-row heuristics and the provenance lookup
            spy.assert_off_loop()

    async def test_query_cached_error_path(self, cache, monkeypatch):
        from ontario_data.cache import InvalidQueryError
        from ontario_data.tools.querying import query_cached

        spy = _spy(monkeypatch, cache, "list_cached")
        with pytest.raises(InvalidQueryError, match="Available tables"):
            await query_cached(sql="SELECT * FROM nope", ctx=_ctx(cache))
        spy.assert_off_loop()

    async def test_profile_data(self, cache, monkeypatch):
        from ontario_data.tools.quality import profile_data

        spies = [_spy(monkeypatch, cache, n) for n in ("execute_sql_dict", "execute_sql", "get_table_name")]
        result = await profile_data(resource_id="r1", ctx=_ctx(cache))

        assert "ds_people_r1" in result
        for spy in spies:
            spy.assert_off_loop()

    async def test_spatial_query(self, cache, monkeypatch):
        from ontario_data.tools.geospatial import spatial_query

        monkeypatch.setattr(cache, "_has_spatial", True)
        monkeypatch.setattr(cache, "execute_sql_dict", lambda sql, params=None: [])
        spy = _spy(monkeypatch, cache, "execute_sql_dict")
        lookup = _spy(monkeypatch, cache, "get_table_name")
        await spatial_query(
            resource_id="r1", operation="contains_point", latitude=43.0, longitude=-79.0, ctx=_ctx(cache),
        )
        spy.assert_off_loop()
        lookup.assert_off_loop()

    async def test_validate_result(self, cache, monkeypatch):
        from ontario_data.tools import validation

        spy = _spy(monkeypatch, validation, "validate")
        result = await validation.validate_result(
            sql='SELECT COUNT(*) AS n FROM "ds_people_r1"', claim="There are 2 people", ctx=_ctx(cache),
        )
        assert "PASS" in result
        spy.assert_off_loop()

    async def test_cache_tools(self, cache, monkeypatch):
        from ontario_data.tools.retrieval import cache_info, cache_manage

        listed = _spy(monkeypatch, cache, "list_cached")
        stats = _spy(monkeypatch, cache, "get_stats")
        assert "ds_people_r1" in await cache_info(ctx=_ctx(cache))
        listed.assert_off_loop()
        stats.assert_off_loop()

        removed = _spy(monkeypatch, cache, "remove_resource")
        await cache_manage(action="remove", resource_id="r1", ctx=_ctx(cache))
        removed.assert_off_loop()
        assert not cache.is_cached("r1")

    async def test_schema_resource(self, cache, monkeypatch):
        from ontario_data.resources import schema_resource

        spy = _spy(monkeypatch, cache, "execute_sql_dict")
        assert '"name"' in await schema_resource("ds_people_r1", _ctx(cache))
        spy.assert_off_loop()


class TestParsingRunsOffTheLoop:
    async def test_csv_download(self, monkeypatch):
        from ontario_data.tools import retrieval

        spy = _spy(monkeypatch, retrieval, "_parse_tabular_bytes")
        monkeypatch.setattr(retrieval, "fetch_bounded", AsyncMock(return_value=b"a,b\n1,2\n"))
        ckan = AsyncMock()
        ckan.resource_show.return_value = {
            "id": "r9", "package_id": "d9", "format": "CSV", "url": "http://example.com/x.csv",
        }
        ckan.package_show.return_value = {"name": "d9"}

        df, _, _ = await retrieval._download_resource_data(ckan, "r9", MagicMock())

        assert df.to_dict("records") == [{"a": 1, "b": 2}]
        spy.assert_off_loop()

    async def test_unsupported_format_still_rejected(self, monkeypatch):
        from ontario_data.tools import retrieval

        monkeypatch.setattr(retrieval, "fetch_bounded", AsyncMock(return_value=b"%PDF"))
        ckan = AsyncMock()
        ckan.resource_show.return_value = {"id": "r9", "format": "PDF", "url": "http://example.com/x.pdf"}
        with pytest.raises(ValueError, match="Unsupported format for tabular import: PDF"):
            await retrieval._download_resource_data(ckan, "r9", MagicMock())

    async def test_datastore_records(self, monkeypatch):
        from ontario_data.tools import retrieval

        spy = _spy(monkeypatch, retrieval, "_records_to_frame")
        ckan = AsyncMock()
        ckan.resource_show.return_value = {"id": "r9", "package_id": "d9", "datastore_active": True}
        ckan.package_show.return_value = {"name": "d9"}
        ckan.datastore_search_all.return_value = {"records": [{"_id": 1, "a": 5}], "truncated": False}

        df, _, _ = await retrieval._download_resource_data(ckan, "r9", MagicMock())

        assert list(df.columns) == ["a"]
        spy.assert_off_loop()

    async def test_arcgis_csv(self, monkeypatch):
        from ontario_data.tools import retrieval

        spy = _spy(monkeypatch, retrieval, "_read_csv_bytes")
        monkeypatch.setattr(retrieval, "fetch_bounded", AsyncMock(return_value=b"a\n1\n"))
        client = AsyncMock()
        client.package_show.return_value = {"name": "d"}
        client.get_download_url.return_value = "http://example.com/d.csv"

        df, _, _ = await retrieval._download_arcgis_resource_data(client, "abc_0", MagicMock())

        assert len(df) == 1
        spy.assert_off_loop()

    async def test_geo_download(self, monkeypatch):
        from ontario_data.tools import geospatial

        geojson = (
            b'{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"n":1},'
            b'"geometry":{"type":"Point","coordinates":[-79.0,43.0]}}]}'
        )
        parse = _spy(monkeypatch, geospatial, "_parse_geo_bytes")
        to_table = _spy(monkeypatch, geospatial, "_geo_frame_to_table")
        monkeypatch.setattr(geospatial, "fetch_bounded", AsyncMock(return_value=geojson))
        ckan = AsyncMock()
        ckan.resource_show.return_value = {
            "id": "g1", "package_id": "d1", "format": "GeoJSON", "url": "http://example.com/g.geojson",
        }
        ckan.package_show.return_value = {"name": "d1"}

        df, _, _ = await geospatial.download_geo_resource_data(ckan, "g1", MagicMock())

        assert len(df) == 1
        parse.assert_off_loop()
        to_table.assert_off_loop()


class TestLoopStaysResponsive:
    async def test_other_tasks_run_during_a_slow_query(self, cache, monkeypatch):
        """While a query blocks for 0.3 s, a concurrent task keeps getting scheduled."""
        from ontario_data.tools.querying import query_cached

        real = cache.query_with_meta
        running = threading.Event()
        done = threading.Event()

        def slow(sql, max_rows=None):
            running.set()
            time.sleep(0.3)
            try:
                return real(sql, max_rows=max_rows)
            finally:
                done.set()

        monkeypatch.setattr(cache, "query_with_meta", slow)
        ticks_during_query = 0

        async def ticker():
            nonlocal ticks_during_query
            while not done.is_set():
                if running.is_set():
                    ticks_during_query += 1
                await asyncio.sleep(0)

        task = asyncio.create_task(ticker())
        await query_cached(sql='SELECT * FROM "ds_people_r1"', ctx=_ctx(cache))
        await task

        assert ticks_during_query > 10

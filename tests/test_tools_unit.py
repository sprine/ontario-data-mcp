"""Unit tests for tool functions using mock context and cache."""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from ontario_data.cache import CacheManager, InvalidQueryError
from ontario_data.portals import PORTALS
from ontario_data.utils import ResourceNotCachedError


def make_mock_context(cache: CacheManager, ckan=None):
    """Create a mock MCP context with cache and optional CKAN client."""
    mock_ckan = ckan or AsyncMock()
    ctx = MagicMock()
    ctx.lifespan_context = {
        "cache": cache,
        "http_client": MagicMock(),
        "portal_configs": PORTALS,
        "portal_clients": {"ontario": mock_ckan},
    }
    ctx.report_progress = AsyncMock()
    return ctx


@pytest.fixture
def cache(tmp_path):
    """Create a fresh CacheManager for testing."""
    c = CacheManager(db_path=str(tmp_path / "test.duckdb"))
    c.initialize()
    yield c


@pytest.fixture
def populated_cache(cache):
    """Cache with a test dataset stored."""
    df = pd.DataFrame({
        "name": ["Alice", "Bob", "Charlie", "Diana"],
        "age": [30, 25, 35, 28],
        "salary": [50000, 60000, 70000, 55000],
    })
    cache.store_resource(
        resource_id="test-r1",
        dataset_id="test-ds1",
        table_name="ds_test_data_test_r1",
        df=df,
        source_url="http://example.com/data.csv",
    )
    return cache


class TestQueryCached:
    @pytest.mark.asyncio
    async def test_valid_select(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        result = await query_cached(
            sql='SELECT * FROM "ds_test_data_test_r1" LIMIT 2',
            ctx=ctx,
        )
        text = result.content[0].text
        assert "**2 rows**" in text
        assert "Alice" in text
        assert "Bob" in text

    @pytest.mark.asyncio
    async def test_rejects_drop(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        with pytest.raises(InvalidQueryError):
            await query_cached(sql='DROP TABLE "ds_test_data_test_r1"', ctx=ctx)

    @pytest.mark.asyncio
    async def test_error_includes_available_tables(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        with pytest.raises(Exception, match="Available tables"):
            await query_cached(sql='SELECT * FROM "nonexistent_table"', ctx=ctx)

    @pytest.mark.asyncio
    async def test_query_cached_returns_structured_content(self, cache):
        """query_cached returns ToolResult with structured_content alongside text."""
        from fastmcp.tools.tool import ToolResult

        from ontario_data.tools.querying import query_cached

        df = pd.DataFrame([{"city": "Toronto", "pop": 2930000}])
        cache.store_resource("r1", "ds1", "test_cities", df, "http://example.com")

        ctx = make_mock_context(cache)
        result = await query_cached('SELECT * FROM "test_cities"', ctx=ctx)

        assert isinstance(result, ToolResult)
        assert result.structured_content is not None
        assert "rows" in result.structured_content
        assert result.structured_content["rows"][0]["city"] == "Toronto"


class TestCacheInfo:
    @pytest.mark.asyncio
    async def test_returns_stats_and_list(self, populated_cache):
        from ontario_data.tools.retrieval import cache_info

        ctx = make_mock_context(populated_cache)
        result = await cache_info(ctx=ctx)
        assert "table_count" in result
        assert "total_rows" in result
        assert "ds_test_data_test_r1" in result


class TestCacheManage:
    @pytest.mark.asyncio
    async def test_remove(self, populated_cache):
        from ontario_data.tools.retrieval import cache_manage

        ctx = make_mock_context(populated_cache)
        result = await cache_manage(action="remove", resource_id="test-r1", ctx=ctx)
        assert "removed" in result
        assert not populated_cache.is_cached("test-r1")

    @pytest.mark.asyncio
    async def test_clear(self, populated_cache):
        from ontario_data.tools.retrieval import cache_manage

        ctx = make_mock_context(populated_cache)
        result = await cache_manage(action="clear", ctx=ctx)
        assert "cleared" in result
        assert "removed_count" in result

    @pytest.mark.asyncio
    async def test_invalid_action(self, cache):
        from ontario_data.tools.retrieval import cache_manage

        ctx = make_mock_context(cache)
        with pytest.raises(ValueError, match="Invalid action"):
            await cache_manage(action="invalid", ctx=ctx)

    @pytest.mark.asyncio
    async def test_refresh_action_rejected(self, cache):
        from ontario_data.tools.retrieval import cache_manage

        ctx = make_mock_context(cache)
        with pytest.raises(ValueError, match="Invalid action"):
            await cache_manage(action="refresh", ctx=ctx)

    @pytest.mark.asyncio
    async def test_remove_requires_resource_id(self, cache):
        from ontario_data.tools.retrieval import cache_manage

        ctx = make_mock_context(cache)
        with pytest.raises(ValueError, match="resource_id is required"):
            await cache_manage(action="remove", ctx=ctx)


class TestProfileData:
    @pytest.mark.asyncio
    async def test_profile_uses_summarize(self, populated_cache):
        from ontario_data.tools.quality import profile_data

        ctx = make_mock_context(populated_cache)
        result = await profile_data(resource_id="test-r1", ctx=ctx)
        assert "row_count" in result
        assert "ds_test_data_test_r1" in result

    @pytest.mark.asyncio
    async def test_profile_not_cached(self, cache):
        from ontario_data.tools.quality import profile_data

        ctx = make_mock_context(cache)
        with pytest.raises(ResourceNotCachedError):
            await profile_data(resource_id="nonexistent", ctx=ctx)

    @pytest.mark.asyncio
    async def test_profile_with_quotes_and_integer_column_names(self, cache):
        """B5: a double quote in a column name broke the duplicate-row query."""
        from ontario_data.tools.quality import profile_data

        df = pd.DataFrame({'size "large"': ["x", "x", "y"], 2020: [1, 1, 2]})
        cache.store_resource("test-quote", "test-ds", "ds_quote_test", df, "http://example.com")
        ctx = make_mock_context(cache)
        result = await profile_data(resource_id="test-quote", ctx=ctx)
        assert "**row_count:** 3" in result
        assert "**duplicate_rows:** 2" in result
        assert 'size "large"' in result
        assert "2020" in result


class TestProfileDataQuality:
    """Tests for merged profile_data (formerly check_data_quality + profile_data)."""

    @pytest.mark.asyncio
    async def test_includes_duplicate_count(self, populated_cache):
        from ontario_data.tools.quality import profile_data

        ctx = make_mock_context(populated_cache)
        result = await profile_data(resource_id="test-r1", ctx=ctx)
        assert "duplicate_rows" in result
        assert "row_count" in result


class TestQueryCachedColumnTypes:
    """Tests for column types in query_cached — numeric VARCHARs are auto-cast."""

    @pytest.mark.asyncio
    async def test_includes_column_types(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        result = await query_cached(
            sql='SELECT * FROM "ds_test_data_test_r1" LIMIT 2',
            ctx=ctx,
        )
        text = result.content[0].text
        # Should include column type info
        assert "VARCHAR" in text or "BIGINT" in text or "INTEGER" in text

    @pytest.mark.asyncio
    async def test_numeric_varchars_auto_cast(self, cache):
        """VARCHAR columns with numeric strings should be auto-cast to DOUBLE."""
        from ontario_data.tools.querying import query_cached

        df = pd.DataFrame({
            "year": ["2020", "2021", "2022", "2023"],
            "value": ["100", "200", "300", "400"],
            "name": ["Alice", "Bob", "Charlie", "Diana"],
        })
        cache.store_resource(
            resource_id="test-varchar",
            dataset_id="test-ds",
            table_name="ds_varchar_test",
            df=df,
            source_url="http://example.com",
        )
        ctx = make_mock_context(cache)
        result = await query_cached(
            sql='SELECT * FROM "ds_varchar_test"',
            ctx=ctx,
        )
        text = result.content[0].text
        # Numeric columns should be DOUBLE, not VARCHAR
        assert "year (DOUBLE)" in text
        assert "value (DOUBLE)" in text
        # String column stays VARCHAR
        assert "name (VARCHAR)" in text
        # No type warnings surfaced to user
        assert "TRY_CAST" not in text


class TestQueryCachedTruncation:
    """Tests for Item 2: row limit with truncation warning."""

    @pytest.mark.asyncio
    async def test_truncation_warning(self, cache):
        from ontario_data.tools.querying import query_cached

        df = pd.DataFrame({
            "id": range(5000),
            "value": range(5000),
        })
        cache.store_resource(
            resource_id="test-big",
            dataset_id="test-ds",
            table_name="ds_big_table",
            df=df,
            source_url="http://example.com",
        )
        ctx = make_mock_context(cache)
        result = await query_cached(
            sql='SELECT * FROM "ds_big_table"',
            ctx=ctx,
        )
        text = result.content[0].text
        assert "truncated" in text.lower()
        assert "2,000" in text
        assert "5,000" in text

    def _big_table(self, cache, rows=5000):
        cache.store_resource(
            resource_id="test-big", dataset_id="test-ds", table_name="ds_big_table",
            df=pd.DataFrame({"id": range(rows)}), source_url="http://example.com",
        )

    @pytest.mark.asyncio
    async def test_count_uses_the_sandboxed_path(self, cache, monkeypatch):
        """I3: the row count used to run on the trusted connection, without a timeout."""
        from ontario_data.tools.querying import query_cached

        self._big_table(cache)
        trusted_sql = []
        real_execute_sql = cache.execute_sql

        def spy_execute_sql(sql, *args, **kwargs):
            trusted_sql.append(sql)
            return real_execute_sql(sql, *args, **kwargs)

        sandboxed = []
        real_sandbox = cache._connect_sandboxed

        def spy_sandbox():
            sandboxed.append(1)
            return real_sandbox()

        monkeypatch.setattr(cache, "execute_sql", spy_execute_sql)
        monkeypatch.setattr(cache, "_connect_sandboxed", spy_sandbox)

        result = await query_cached(sql='SELECT * FROM "ds_big_table" -- all of it', ctx=make_mock_context(cache))

        assert result.structured_content["total_rows"] == 5000
        assert len(sandboxed) == 2  # the query and its count
        assert not [q for q in trusted_sql if "ds_big_table\" -- all of it" in q]

    @pytest.mark.asyncio
    async def test_count_is_subject_to_the_query_timeout(self, cache, monkeypatch):
        """A count that cannot finish in time is abandoned, and the answer says so."""
        import time

        from ontario_data.tools.querying import MAX_QUERY_ROWS, query_cached

        monkeypatch.setattr(CacheManager, "QUERY_TIMEOUT", 0.5)
        started = time.monotonic()
        # Streams its first rows immediately, but counting needs all 10^12 of them.
        result = await query_cached(
            sql="SELECT a.range AS x FROM range(1000000) a, range(1000000) b",
            ctx=make_mock_context(cache),
        )

        assert time.monotonic() - started < 10
        assert len(result.structured_content["rows"]) == MAX_QUERY_ROWS
        assert result.structured_content["truncated"] is True
        assert f"of at least {MAX_QUERY_ROWS + 1:,} rows" in result.content[0].text

    def test_count_rows_rejects_writes(self, cache):
        self._big_table(cache, rows=3)
        assert cache.count_rows('SELECT * FROM "ds_big_table";') == 3
        with pytest.raises(InvalidQueryError):
            cache.count_rows('DELETE FROM "ds_big_table"')
        assert cache.count_rows('SELECT * FROM "ds_big_table"') == 3

    @pytest.mark.asyncio
    async def test_no_truncation_with_limit(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        result = await query_cached(
            sql='SELECT * FROM "ds_test_data_test_r1" LIMIT 2',
            ctx=ctx,
        )
        text = result.content[0].text
        assert "truncated" not in text.lower()


class TestQueryCachedEchoSQL:
    """Tests for Item 3: echo executed SQL in results."""

    @pytest.mark.asyncio
    async def test_sql_echoed(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        sql = 'SELECT * FROM "ds_test_data_test_r1" LIMIT 2'
        ctx = make_mock_context(populated_cache)
        result = await query_cached(sql=sql, ctx=ctx)
        text = result.content[0].text
        assert sql in text
        assert "**Query:**" in text


class TestQueryCachedHeuristicWarnings:
    """Tests for Item 5: post-query heuristic warnings."""

    @pytest.mark.asyncio
    async def test_count_star_warning(self, cache):
        from ontario_data.tools.querying import query_cached

        df = pd.DataFrame({
            "region": ["A", "B", "C"],
            "No_of_Exceedances": [10, 20, 30],
        })
        cache.store_resource(
            resource_id="test-count",
            dataset_id="test-ds",
            table_name="ds_count_test",
            df=df,
            source_url="http://example.com",
        )
        ctx = make_mock_context(cache)
        result = await query_cached(
            sql='SELECT COUNT(*) FROM "ds_count_test"',
            ctx=ctx,
        )
        text = result.content[0].text
        assert "SUM" in text
        assert "No_of_Exceedances" in text

    @pytest.mark.asyncio
    async def test_zero_rows_warning(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        result = await query_cached(
            sql='SELECT * FROM "ds_test_data_test_r1" WHERE name = \'Nonexistent\'',
            ctx=ctx,
        )
        text = result.content[0].text
        assert "0 rows returned but table has" in text

    @pytest.mark.asyncio
    async def test_few_groups_warning(self, cache):
        from ontario_data.tools.querying import query_cached

        df = pd.DataFrame({
            "category": ["A"] * 2000 + ["B"] * 1000,
            "value": range(3000),
        })
        cache.store_resource(
            resource_id="test-groups",
            dataset_id="test-ds",
            table_name="ds_groups_test",
            df=df,
            source_url="http://example.com",
        )
        ctx = make_mock_context(cache)
        result = await query_cached(
            sql='SELECT category, COUNT(*) FROM "ds_groups_test" GROUP BY category',
            ctx=ctx,
        )
        text = result.content[0].text
        assert "Only 2 groups from" in text

    @pytest.mark.asyncio
    async def test_count_star_suggestion_quotes_the_column(self, cache):
        from ontario_data.tools.querying import query_cached

        df = pd.DataFrame({"region": ["A", "B"], 'count "est"': [10, 20]})
        cache.store_resource("test-cq", "test-ds", "ds_count_quote", df, "http://example.com")
        result = await query_cached(sql='SELECT COUNT(*) FROM "ds_count_quote"', ctx=make_mock_context(cache))
        assert 'SUM("count ""est""")' in result.content[0].text


class TestSpatialQueryValidation:
    """Tests for Item 8: parameterized spatial queries + coordinate validation."""

    @pytest.mark.asyncio
    async def test_invalid_latitude(self, populated_cache):
        from ontario_data.tools.geospatial import spatial_query

        ctx = make_mock_context(populated_cache)
        with pytest.raises(ValueError, match=r"Latitude .* out of range"):
            await spatial_query(
                resource_id="test-r1",
                operation="contains_point",
                latitude=9999,
                longitude=-79.0,
                ctx=ctx,
            )

    @pytest.mark.asyncio
    async def test_invalid_longitude(self, populated_cache):
        from ontario_data.tools.geospatial import spatial_query

        ctx = make_mock_context(populated_cache)
        with pytest.raises(ValueError, match=r"Longitude .* out of range"):
            await spatial_query(
                resource_id="test-r1",
                operation="contains_point",
                latitude=43.0,
                longitude=999,
                ctx=ctx,
            )

    @pytest.mark.asyncio
    async def test_invalid_radius(self, populated_cache):
        from ontario_data.tools.geospatial import spatial_query

        ctx = make_mock_context(populated_cache)
        with pytest.raises(ValueError, match="Radius must be positive"):
            await spatial_query(
                resource_id="test-r1",
                operation="within_radius",
                latitude=43.0,
                longitude=-79.0,
                radius_km=-5,
                ctx=ctx,
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bbox, message", [
        ([-80.0, 43.0, -79.0], "must have 4 values"),
        ([-200.0, 43.0, -79.0, 44.0], "longitudes out of range"),
        ([-80.0, 43.0, -79.0, 95.0], "latitudes out of range"),
    ])
    async def test_invalid_bbox(self, populated_cache, bbox, message):
        from ontario_data.tools.geospatial import spatial_query

        ctx = make_mock_context(populated_cache)
        with pytest.raises(ValueError, match=message):
            await spatial_query(resource_id="test-r1", operation="within_bbox", bbox=bbox, ctx=ctx)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kwargs", [
        {"operation": "nearest", "latitude": 43.0, "longitude": -79.0},
        {"operation": "contains_point", "latitude": 43.0},
        {"operation": "within_radius", "latitude": 43.0, "longitude": -79.0},
        {"operation": "within_bbox"},
    ])
    async def test_invalid_operation_or_missing_parameters(self, populated_cache, kwargs):
        from ontario_data.tools.geospatial import spatial_query

        ctx = make_mock_context(populated_cache)
        with pytest.raises(ValueError, match=r"Invalid operation .* or missing parameters"):
            await spatial_query(resource_id="test-r1", ctx=ctx, **kwargs)

    @pytest.mark.asyncio
    async def test_input_errors_come_before_cache_lookup(self, cache):
        """Even for a resource that is not cached, a bad coordinate is the error reported."""
        from ontario_data.tools.geospatial import spatial_query

        ctx = make_mock_context(cache)
        with pytest.raises(ValueError, match="Latitude"):
            await spatial_query(resource_id="not-cached", operation="contains_point",
                                latitude=123, longitude=-79.0, ctx=ctx)

    @pytest.mark.asyncio
    async def test_valid_request_without_extension_reports_extension(self, populated_cache, monkeypatch):
        from ontario_data.tools.geospatial import spatial_query
        from ontario_data.utils import SpatialExtensionError

        monkeypatch.setattr(populated_cache, "_has_spatial", False)
        ctx = make_mock_context(populated_cache)
        with pytest.raises(SpatialExtensionError):
            await spatial_query(resource_id="test-r1", operation="contains_point",
                                latitude=43.0, longitude=-79.0, ctx=ctx)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kwargs, fragment, n_params", [
        ({"operation": "contains_point", "latitude": 43.0, "longitude": -79.0}, "ST_Contains", 4),
        ({"operation": "within_radius", "latitude": 43.0, "longitude": -79.0, "radius_km": 5}, "distance_km <= ?", 12),
        ({"operation": "within_bbox", "bbox": [-80.0, 43.0, -79.0, 44.0]}, "ST_MakeEnvelope", 4),
    ])
    async def test_builds_parameterised_sql(self, cache, monkeypatch, kwargs, fragment, n_params):
        """The SQL itself needs the spatial extension, so only its construction is checked."""
        from ontario_data.tools.geospatial import spatial_query

        df = pd.DataFrame({"name": ["a"], "geometry_wkt": ["POINT (-79 43)"]})
        cache.store_resource("geo-r1", "ds", 'geo_ontario_we"ird_geo-r1', df, "http://example.com")
        monkeypatch.setattr(cache, "_has_spatial", True)
        seen = {}

        def fake_execute(sql, params=None):
            seen["sql"], seen["params"] = sql, params
            return []

        monkeypatch.setattr(cache, "execute_sql_dict", fake_execute)
        result = await spatial_query(resource_id="geo-r1", limit=-5, ctx=make_mock_context(cache), **kwargs)

        assert fragment in seen["sql"]
        assert 'FROM "geo_ontario_we""ird_geo-r1"' in seen["sql"]
        assert "LIMIT 1\n" in seen["sql"]
        assert len(seen["params"]) == n_params == seen["sql"].count("?")
        assert "**0 rows**" in result
        assert "The table has 1 features with geometry." in result


class TestQueryCachedProvenance:
    """Tests for Item 10: data provenance in query_cached results."""

    @pytest.mark.asyncio
    async def test_provenance_in_response(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        result = await query_cached(
            sql='SELECT * FROM "ds_test_data_test_r1" LIMIT 2',
            ctx=ctx,
        )
        text = result.content[0].text
        assert "**Source:**" in text
        assert "test-r1" in text
        assert "Downloaded:" in text

    @pytest.mark.asyncio
    @pytest.mark.parametrize("days, expected", [(30, "Status: fresh"), (-1, "Status: **stale**")])
    async def test_status_reflects_expiry(self, populated_cache, days, expected):
        """B8: with expires_at set (as download_resource always does) the
        aware/naive comparison raised TypeError and the Source line vanished."""
        from datetime import datetime, timedelta, timezone

        from ontario_data.tools.querying import query_cached

        populated_cache.update_expires_at("test-r1", datetime.now(timezone.utc) + timedelta(days=days))
        ctx = make_mock_context(populated_cache)
        result = await query_cached(sql='SELECT * FROM "ds_test_data_test_r1" LIMIT 2', ctx=ctx)
        text = result.content[0].text
        assert "**Source:** `ds_test_data_test_r1`" in text
        assert expected in text

    @pytest.mark.asyncio
    async def test_status_without_expiry_uses_default_window(self, populated_cache):
        from ontario_data.tools.querying import query_cached

        ctx = make_mock_context(populated_cache)
        result = await query_cached(sql='SELECT * FROM "ds_test_data_test_r1" LIMIT 2', ctx=ctx)
        # No expires_at recorded: same 30-day default as cache_info.
        assert "Status: fresh" in result.content[0].text


class TestProfileDataAutoCast:
    """Tests that profile_data works correctly with auto-cast numeric columns."""

    @pytest.mark.asyncio
    async def test_auto_cast_columns_profiled_as_double(self, cache):
        from ontario_data.tools.quality import profile_data

        df = pd.DataFrame({
            "year": ["2020", "2021", "2022", "2023"],
            "name": ["Alice", "Bob", "Charlie", "Diana"],
        })
        cache.store_resource(
            resource_id="test-qv",
            dataset_id="test-ds",
            table_name="ds_quality_varchar_test",
            df=df,
            source_url="http://example.com",
        )
        ctx = make_mock_context(cache)
        result = await profile_data(resource_id="test-qv", ctx=ctx)
        # No type warnings or TRY_CAST hints in output
        assert "type_warnings" not in result
        assert "TRY_CAST" not in result
        assert "year" in result

    @pytest.mark.asyncio
    async def test_auto_cast_stats_in_summarize(self, cache):
        """SUMMARIZE gets real numeric stats since columns are auto-cast to DOUBLE."""
        from ontario_data.tools.quality import profile_data

        df = pd.DataFrame({
            "amount": ["10", "20", "30", "40"],
            "label": ["a", "b", "c", "d"],
        })
        cache.store_resource(
            resource_id="test-numstats",
            dataset_id="test-ds",
            table_name="ds_quality_numstats_test",
            df=df,
            source_url="http://example.com",
        )
        ctx = make_mock_context(cache)
        result = await profile_data(resource_id="test-numstats", ctx=ctx)
        # No separate numeric_varchar_stats needed — SUMMARIZE handles DOUBLE columns
        assert "numeric_varchar_stats" not in result
        assert "amount" in result

    @pytest.mark.asyncio
    async def test_mixed_values_are_kept_as_text(self, cache):
        """Mixed numeric/non-numeric values stay text so "N/A" is not turned into NULL.

        (This test used to document the lossy behaviour: at 90% numeric the
        column was cast and "N/A" silently became NULL.)
        """
        from ontario_data.tools.quality import profile_data

        df = pd.DataFrame({
            "value": ["100", "200", "300", "400", "500", "600", "700", "800", "900", "N/A"],
            "name": ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"],
        })
        cache.store_resource(
            resource_id="test-mixed",
            dataset_id="test-ds",
            table_name="ds_quality_mixed_test",
            df=df,
            source_url="http://example.com",
        )
        ctx = make_mock_context(cache)
        result = await profile_data(resource_id="test-mixed", ctx=ctx)
        assert "type_warnings" not in result
        assert cache.execute_sql(
            """SELECT count(*) FROM "ds_quality_mixed_test" WHERE "value" = 'N/A'"""
        )[0][0] == 1
        assert cache.execute_sql(
            'SELECT count(*) FROM "ds_quality_mixed_test" WHERE "value" IS NULL'
        )[0][0] == 0


class TestNumericVarcharAutoCast:
    """Tests that numeric VARCHAR columns are auto-cast to DOUBLE at download time."""

    def test_numeric_columns_cast_to_double(self, cache):
        df = pd.DataFrame({
            "year": ["2020", "2021", "2022"],
            "name": ["Alice", "Bob", "Charlie"],
            "amount": ["100.5", "200.3", "300.1"],
        })
        cache.store_resource(
            resource_id="test-tw",
            dataset_id="test-ds",
            table_name="ds_type_warn_test",
            df=df,
            source_url="http://example.com",
        )
        # Columns should now be DOUBLE in the table
        columns = cache.execute_sql('DESCRIBE "ds_type_warn_test"')
        col_types = {c[0]: str(c[1]) for c in columns}
        assert col_types["year"] == "DOUBLE"
        assert col_types["amount"] == "DOUBLE"
        assert "VARCHAR" in col_types["name"]

    def test_comma_formatted_numbers_cast(self, cache):
        df = pd.DataFrame({
            "award": ["1,234,567", "2,345,678", "3,456,789"],
            "name": ["Project A", "Project B", "Project C"],
        })
        cache.store_resource(
            resource_id="test-comma",
            dataset_id="test-ds",
            table_name="ds_comma_test",
            df=df,
            source_url="http://example.com",
        )
        columns = cache.execute_sql('DESCRIBE "ds_comma_test"')
        col_types = {c[0]: str(c[1]) for c in columns}
        assert col_types["award"] == "DOUBLE"
        # Verify actual values
        vals = cache.execute_sql('SELECT "award" FROM "ds_comma_test" ORDER BY "award"')
        assert vals[0][0] == 1234567.0


class TestDownloadResourceAlreadyCached:
    @pytest.mark.asyncio
    async def test_returns_staleness_info(self, populated_cache):
        from ontario_data.tools.retrieval import download_resource

        ctx = make_mock_context(populated_cache)
        result = await download_resource(resource_id="test-r1", ctx=ctx)
        assert "already_cached" in result
        assert "ds_test_data_test_r1" in result


class TestDownloadResourceTypeConversions:
    """B4: download_resource says what was cast and what was left as text."""

    def _ckan(self, records):
        ckan = AsyncMock()
        ckan.resource_show.return_value = {
            "id": "res-types", "package_id": "pkg-1", "format": "CSV",
            "url": "https://example.com/d.csv", "datastore_active": True,
        }
        ckan.package_show.return_value = {"id": "pkg-1", "name": "cases", "update_frequency": "monthly"}
        ckan.datastore_search_all.return_value = {
            "records": records, "fields": [], "total": len(records),
        }
        return ckan

    @pytest.mark.asyncio
    async def test_reports_cast_and_kept_columns(self, cache):
        from ontario_data.tools.retrieval import download_resource

        records = [{"_id": i, "year": "2020", "cases": str(i * 10), "unit": "0012"} for i in range(1, 10)]
        records.append({"_id": 10, "year": "2021", "cases": "<5", "unit": "0013"})
        ctx = make_mock_context(cache, self._ckan(records))

        result = await download_resource(resource_id="ontario:res-types", ctx=ctx)

        assert "**type_conversions**" in result
        assert "| year | cast_to_double |" in result
        assert "| cases | kept_as_text | 1 of 10 values are not numeric (e.g. '<5')" in result
        assert "| unit | kept_as_text |" in result and "leading zeros" in result

        # ...and again from the cache metadata on the already-cached path.
        again = await download_resource(resource_id="ontario:res-types", ctx=ctx)
        assert "already_cached" in again
        assert "| cases | kept_as_text |" in again

    @pytest.mark.asyncio
    async def test_no_section_when_nothing_to_report(self, cache):
        from ontario_data.tools.retrieval import download_resource

        records = [{"_id": 1, "name": "a", "n": 1}, {"_id": 2, "name": "b", "n": 2}]
        ctx = make_mock_context(cache, self._ckan(records))
        result = await download_resource(resource_id="ontario:res-types", ctx=ctx)
        assert "downloaded" in result
        assert "type_conversions" not in result

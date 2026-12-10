"""I8: small fixes that do not belong to a larger feature's test module."""
from __future__ import annotations

import argparse
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pandas as pd
import pytest

from ontario_data.cache import CacheManager, extract_table_names
from ontario_data.portals import PORTALS


@pytest.fixture
def cache(tmp_path):
    mgr = CacheManager(str(tmp_path / "hk.duckdb"))
    mgr.initialize()
    return mgr


def _ctx(cache):
    ctx = MagicMock()
    ctx.lifespan_context = {
        "cache": cache,
        "http_client": MagicMock(),
        "portal_configs": PORTALS,
        "portal_clients": {"ontario": AsyncMock()},
    }
    ctx.report_progress = AsyncMock()
    return ctx


class TestCacheListJson:
    def test_empty_cache_prints_an_empty_json_array(self, cache, capsys):
        from ontario_data.cli import cmd_list

        with patch("ontario_data.cli._make_cache", return_value=cache):
            cmd_list(argparse.Namespace(json=True))

        assert json.loads(capsys.readouterr().out) == []

    def test_empty_cache_text_output_is_unchanged(self, cache, capsys):
        from ontario_data.cli import cmd_list

        with patch("ontario_data.cli._make_cache", return_value=cache):
            cmd_list(argparse.Namespace(json=False))

        assert capsys.readouterr().out.strip() == "Cache is empty."

    def test_populated_cache_json(self, cache, capsys):
        from ontario_data.cli import cmd_list

        cache.store_resource("r1", "ds1", "ds_a", pd.DataFrame({"x": [1]}), "http://e")
        with patch("ontario_data.cli._make_cache", return_value=cache):
            cmd_list(argparse.Namespace(json=True))

        out = json.loads(capsys.readouterr().out)
        assert [item["resource_id"] for item in out] == ["r1"]
        assert out[0]["is_stale"] is False


class TestExtractTableNames:
    @pytest.mark.parametrize("sql, expected", [
        ('SELECT * FROM "ds_a"', ["ds_a"]),
        ('select * from "ds_a" a join "ds_b" b on a.id = b.id', ["ds_a", "ds_b"]),
        ('SELECT * FROM "ds_a" LEFT OUTER JOIN "geo_b" USING (id)', ["ds_a", "geo_b"]),
        ("SELECT * FROM ds_a JOIN geo_b USING (id)", ["ds_a", "geo_b"]),
        ("SELECT * FROM DS_Mixed_Case", ["ds_mixed_case"]),
        ('SELECT * FROM "ds_a" UNION ALL SELECT * FROM "ds_a"', ["ds_a"]),
        ('SELECT * FROM "we""ird"', ['we"ird']),
        ("SELECT * FROM other_table", []),          # unquoted names without a cache prefix
        ("SELECT * FROM (SELECT 1) sub", []),
        ("SELECT 42", []),
        ('SELECT * FROM\n  "ds_a"\nJOIN\n  "ds_b" USING (id)', ["ds_a", "ds_b"]),
        ('WITH "t" AS (SELECT * FROM "ds_a") SELECT * FROM "t"', ["ds_a"]),
        ("WITH ds_tmp AS (SELECT * FROM ds_a), x AS (SELECT * FROM ds_tmp) SELECT * FROM x JOIN ds_b USING (id)",
         ["ds_a", "ds_b"]),
        ('SELECT x FROM "ds_a" WHERE y IN (SELECT y FROM "ds_c")', ["ds_a", "ds_c"]),
        ("SELECT EXTRACT(year FROM d) FROM ds_a", ["ds_a"]),
    ])
    def test_extraction(self, sql, expected):
        assert extract_table_names(sql) == expected

    def test_both_modules_use_the_shared_helper(self):
        from ontario_data import validate_results
        from ontario_data.tools import querying

        assert querying.extract_table_names is extract_table_names
        assert validate_results.extract_table_names is extract_table_names
        assert not hasattr(querying, "_TABLE_RE")
        assert not hasattr(validate_results, "_TABLE_RE")


class TestTableDetectionInTools:
    @pytest.fixture
    def two_tables(self, cache):
        cache.store_resource("ra", "dsa", "ds_people", pd.DataFrame({"id": [1, 2], "name": ["a", "b"]}), "http://e/a")
        cache.store_resource("rb", "dsb", "ds_cities", pd.DataFrame({"id": [1], "city": ["x"]}), "http://e/b")
        return cache

    async def test_provenance_covers_joined_and_unquoted_tables(self, two_tables):
        """Only the quoted FROM table used to get a Source line."""
        from ontario_data.tools.querying import query_cached

        result = await query_cached(
            sql='SELECT p.name, c.city FROM ds_people p JOIN "ds_cities" c ON p.id = c.id', ctx=_ctx(two_tables),
        )
        text = result.content[0].text
        assert "**Source:** `ds_people` | Resource: `ra`" in text
        assert "**Source:** `ds_cities` | Resource: `rb`" in text

    async def test_zero_row_warning_for_unquoted_table(self, two_tables):
        from ontario_data.tools.querying import query_cached

        result = await query_cached(sql="SELECT * FROM ds_people WHERE id > 99", ctx=_ctx(two_tables))
        assert any("0 rows returned but table has 2 rows" in w for w in result.structured_content["warnings"])

    def test_validation_checks_unquoted_and_joined_tables(self, two_tables):
        from ontario_data.validate_results import validate

        result = validate(
            sql="SELECT c.city FROM ds_people p JOIN ds_cities c ON p.id = c.id", claim='The city is "x".',
            cache=two_tables,
        )
        assert result.valid is True
        currency = result.steps[result.steps.index("**Check 2 — Data Currency:**"):]
        assert any('"ds_people"' in s and "fresh" in s for s in currency)
        assert any('"ds_cities"' in s and "fresh" in s for s in currency)

    def test_validation_does_not_mistake_a_cte_for_a_missing_table(self, two_tables):
        from ontario_data.validate_results import validate

        result = validate(
            sql='WITH "totals" AS (SELECT COUNT(*) AS n FROM "ds_people") SELECT n FROM "totals"',
            claim="There are 2 people.", cache=two_tables,
        )
        assert result.valid is True
        assert not any("totals" in s and "no cache record" in s for s in result.steps)


class TestSemicolonGuidanceRemoved:
    """Since S1 the validator tokenises SQL; semicolons inside values just work."""

    async def test_value_with_semicolon_matches_with_equality(self, cache):
        from ontario_data.tools.querying import query_cached

        cache.store_resource("r1", "ds1", "ds_notes", pd.DataFrame({"note": ["a;b", "c"]}), "http://e")
        result = await query_cached(sql="""SELECT note FROM "ds_notes" WHERE note = 'a;b'""", ctx=_ctx(cache))
        assert result.structured_content["rows"] == [{"note": "a;b"}]

    async def test_no_tool_text_still_warns_about_semicolons(self):
        from ontario_data.resources import duckdb_sql_guide
        from ontario_data.server import mcp
        from ontario_data.tools.querying import query_cached

        assert "semicolon" not in (mcp.instructions or "").lower()
        assert "semicolon" not in (await duckdb_sql_guide()).lower()
        assert "semicolon" not in (query_cached.__doc__ or "").lower()


class TestLifespanCleanup:
    async def test_clients_are_closed_when_the_server_body_raises(self):
        from ontario_data.server import lifespan

        portal_client = AsyncMock()
        with pytest.raises(RuntimeError, match="boom"):
            async with lifespan(None) as state:
                state["portal_clients"]["ontario"] = portal_client
                http_client = state["http_client"]
                raise RuntimeError("boom")

        portal_client.close.assert_awaited_once()
        assert http_client.is_closed

    async def test_one_failing_close_does_not_leak_the_rest(self):
        from ontario_data.server import lifespan

        bad, good = AsyncMock(), AsyncMock()
        bad.close.side_effect = OSError("socket already gone")
        async with lifespan(None) as state:
            state["portal_clients"].update({"ontario": bad, "toronto": good})
            http_client = state["http_client"]

        good.close.assert_awaited_once()
        assert http_client.is_closed

    async def test_normal_shutdown(self):
        from ontario_data.server import lifespan

        client = AsyncMock()
        async with lifespan(None) as state:
            state["portal_clients"]["ontario"] = client
            http_client = state["http_client"]
            assert not http_client.is_closed

        client.close.assert_awaited_once()
        assert http_client.is_closed


class TestCacheManageRemove:
    async def test_reports_a_resource_that_was_not_cached(self, cache):
        """Used to answer status "removed" for any ID at all."""
        from ontario_data.tools.retrieval import cache_manage

        result = await cache_manage(action="remove", resource_id="toronto:never-downloaded", ctx=_ctx(cache))

        assert "**status:** not_cached" in result
        assert "never-downloaded" in result
        assert "removed" not in result.split("**detail:**")[0]

    async def test_removing_a_cached_resource_is_unchanged(self, cache):
        from ontario_data.tools.retrieval import cache_manage

        cache.store_resource("r1", "ds1", "ds_a", pd.DataFrame({"x": [1]}), "http://e")
        result = await cache_manage(action="remove", resource_id="r1", ctx=_ctx(cache))

        assert "**status:** removed" in result
        assert not cache.is_cached("r1")

    def test_remove_resource_return_value(self, cache):
        cache.store_resource("r1", "ds1", "ds_a", pd.DataFrame({"x": [1]}), "http://e")
        assert cache.remove_resource("r1") is True
        assert cache.remove_resource("r1") is False

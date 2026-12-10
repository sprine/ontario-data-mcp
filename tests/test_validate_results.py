"""Tests for validate_results module."""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from ontario_data.cache import CacheManager
from ontario_data.portals import PORTALS
from ontario_data.validate_results import (
    ValidationResult,
    _extract_facts,
    validate,
)


@pytest.fixture
def cache(tmp_path):
    """Create a fresh CacheManager for testing."""
    c = CacheManager(db_path=str(tmp_path / "test.duckdb"))
    c.initialize()
    yield c


def _store(cache, table_name, df, resource_id="r1", dataset_id="ds1"):
    """Helper to store a DataFrame in the cache."""
    cache.store_resource(
        resource_id=resource_id,
        dataset_id=dataset_id,
        table_name=table_name,
        df=df,
        source_url="http://example.com/data.csv",
    )


def make_mock_context(cache: CacheManager):
    ctx = MagicMock()
    ctx.lifespan_context = {
        "cache": cache,
        "http_client": MagicMock(),
        "portal_configs": PORTALS,
        "portal_clients": {"ontario": AsyncMock()},
    }
    ctx.report_progress = AsyncMock()
    return ctx


# ---------------------------------------------------------------------------
# ValidationResult __bool__ guard
# ---------------------------------------------------------------------------


class TestValidationResultBool:
    def test_bool_raises_type_error(self):
        r = ValidationResult(valid=True, summary="ok")
        with pytest.raises(TypeError, match="Do not use ValidationResult"):
            bool(r)

    def test_if_raises_type_error(self):
        r = ValidationResult(valid=False, summary="nope")
        with pytest.raises(TypeError):
            if r:
                pass


# ---------------------------------------------------------------------------
# Fact extraction
# ---------------------------------------------------------------------------


class TestExtractFacts:
    def test_percentage(self):
        facts = _extract_facts("Usage increased by 45.2% last year.")
        assert len(facts) == 1
        assert facts[0].kind == "percentage"
        assert facts[0].value == 45.2

    def test_comma_formatted_number(self):
        facts = _extract_facts("Toronto had 12,345 building permits.")
        assert any(f.value == 12345 and f.kind == "integer" for f in facts)

    def test_float(self):
        facts = _extract_facts("Average was 3.14 units.")
        assert any(f.value == pytest.approx(3.14) and f.kind == "float" for f in facts)

    def test_plain_integer(self):
        facts = _extract_facts("There were 42 incidents.")
        assert any(f.value == 42 and f.kind == "integer" for f in facts)

    def test_quoted_string(self):
        facts = _extract_facts('The top category was "residential".')
        assert any(f.value == "residential" and f.kind == "string" for f in facts)

    def test_no_double_extraction_percent(self):
        """Percentage value should not also appear as a plain number."""
        facts = _extract_facts("Growth was 20%.")
        assert len(facts) == 1
        assert facts[0].kind == "percentage"

    def test_no_facts(self):
        facts = _extract_facts("Data looks good overall.")
        assert len(facts) == 0


# ---------------------------------------------------------------------------
# Check 1: Claim vs Query Results
# ---------------------------------------------------------------------------


class TestClaimVsResults:
    def test_correct_claim_single_number(self, cache):
        _store(cache, "t_permits", pd.DataFrame({
            "city": ["Toronto"],
            "permits": [12345],
        }))
        result = validate(
            sql='SELECT * FROM "t_permits"',
            claim="Toronto had 12,345 permits.",
            cache=cache,
        )
        assert result.valid is True

    def test_wrong_number(self, cache):
        _store(cache, "t_permits", pd.DataFrame({
            "city": ["Toronto"],
            "permits": [12345],
        }))
        result = validate(
            sql='SELECT * FROM "t_permits"',
            claim="Toronto had 99,999 permits.",
            cache=cache,
        )
        assert result.valid is False

    def test_no_numbers_in_claim(self, cache):
        _store(cache, "t_permits", pd.DataFrame({
            "city": ["Toronto"],
            "permits": [12345],
        }))
        result = validate(
            sql='SELECT * FROM "t_permits"',
            claim="Toronto had many permits.",
            cache=cache,
        )
        assert result.valid is None

    def test_percentage_vs_fraction(self, cache):
        """45.2% in claim should match 0.452 in data."""
        _store(cache, "t_rates", pd.DataFrame({
            "category": ["residential"],
            "rate": [0.452],
        }))
        result = validate(
            sql='SELECT * FROM "t_rates"',
            claim='The "residential" rate was 45.2%.',
            cache=cache,
        )
        assert result.valid is True

    def test_percentage_as_whole_number(self, cache):
        """45.2% in claim should also match 45.2 in data."""
        _store(cache, "t_rates", pd.DataFrame({
            "category": ["A"],
            "pct": [45.2],
        }))
        result = validate(
            sql='SELECT * FROM "t_rates"',
            claim="Category A had 45.2% share.",
            cache=cache,
        )
        assert result.valid is True

    def test_derived_value_not_hard_fail(self, cache):
        """A derived number (e.g. 'grew by 20%') with other facts found → unverifiable."""
        _store(cache, "t_growth", pd.DataFrame({
            "year": [2022, 2023],
            "count": [100, 120],
        }))
        result = validate(
            sql='SELECT * FROM "t_growth"',
            claim="Count grew by 20% from 100 to 120.",
            cache=cache,
        )
        # 100 and 120 found, 20% is derived → should not be a hard fail
        assert result.valid is not False

    def test_empty_result_set(self, cache):
        _store(cache, "t_empty", pd.DataFrame({
            "city": pd.Series([], dtype=str),
            "permits": pd.Series([], dtype=int),
        }))
        result = validate(
            sql='SELECT * FROM "t_empty"',
            claim="Toronto had 100 permits.",
            cache=cache,
        )
        assert result.valid is None

    def test_invalid_query_error(self, cache):
        result = validate(
            sql="DROP TABLE foo",
            claim="Some claim.",
            cache=cache,
        )
        assert result.valid is False
        assert any("SQL failed validation" in s for s in result.steps)

    def test_syntax_error_is_unverifiable_not_a_failed_claim(self, cache):
        result = validate(sql="SELEC 1", claim="The answer is 1.", cache=cache)
        assert result.valid is None
        assert any("Query execution failed" in s for s in result.steps)

    def test_string_case_insensitive(self, cache):
        _store(cache, "t_cities", pd.DataFrame({
            "city": ["Toronto"],
            "count": [500],
        }))
        result = validate(
            sql='SELECT * FROM "t_cities"',
            claim='"toronto" had 500 incidents.',
            cache=cache,
        )
        assert result.valid is True

    def test_float_tolerance(self, cache):
        """Display rounding should still pass (499.7 vs 500)."""
        _store(cache, "t_vals", pd.DataFrame({
            "metric": ["cost"],
            "value": [499.7],
        }))
        result = validate(
            sql='SELECT * FROM "t_vals"',
            claim="The cost was 500.",
            cache=cache,
        )
        # 500 is an integer, exact match required
        # 499.7 != 500 exactly → fail
        assert result.valid is False

    def test_float_claim_with_tolerance(self, cache):
        """Float claim 499.9 should match 499.7 within tolerance."""
        _store(cache, "t_vals", pd.DataFrame({
            "metric": ["cost"],
            "value": [499.7],
        }))
        result = validate(
            sql='SELECT * FROM "t_vals"',
            claim="The cost was 499.9.",
            cache=cache,
        )
        assert result.valid is True


class TestNumericTolerance:
    """B7: tolerance follows the precision of the claim, not a flat 0.5."""

    def _validate(self, cache, data_value, claim):
        _store(cache, "t_tol", pd.DataFrame({"metric": ["m"], "value": [data_value]}))
        return validate(sql='SELECT value FROM "t_tol"', claim=claim, cache=cache)

    @pytest.mark.parametrize("data_value, claim", [
        (0.1, "The rate was 45.2%."),      # 0.452 vs 0.1 passed with abs_tol=0.5
        (0.1, "The ratio was 0.55."),
        (0.9, "The ratio was 0.55."),
        (45.9, "The share was 45.2%."),
        (0.46, "The share was 45.2%."),
        (12.0, "The average was 12.4."),
        (0.0, "The ratio was 0.3."),
    ])
    def test_false_claims_do_not_pass(self, cache, data_value, claim):
        assert self._validate(cache, data_value, claim).valid is False

    @pytest.mark.parametrize("data_value, claim", [
        (0.4519, "The rate was 45.2%."),
        (45.2, "The rate was 45.2%."),
        (45.23, "The rate was 45.2%."),    # rounds to 45.2
        (0.452, "The rate was 45.2%."),
        (0.4549, "The rate was 45%."),     # 45.49% rounds to 45%
        (12.449, "The average was 12.4."),
        (12.351, "The average was 12.4."),
        (0.5549, "The ratio was 0.55."),
        (1234.5, "The total was 1,234.50."),
    ])
    def test_correctly_rounded_claims_pass(self, cache, data_value, claim):
        assert self._validate(cache, data_value, claim).valid is True

    def test_decimals_are_extracted(self):
        by_raw = {f.raw: f for f in _extract_facts("Up 45.2% to 1,234.50 from 7 (0.125 each)")}
        assert by_raw["45.2%"].decimals == 1
        assert by_raw["1,234.50"].decimals == 2
        assert by_raw["7"].decimals == 0
        assert by_raw["0.125"].decimals == 3
        assert by_raw["0.125"].half_unit == pytest.approx(0.0005)


# ---------------------------------------------------------------------------
# Check 2: Data Currency
# ---------------------------------------------------------------------------


def _age_table(cache, resource_id, *, downloaded_days_ago, expires_in_days):
    """Rewrite a cache entry's timestamps (naive UTC, as store_resource writes them)."""
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    cache.execute_sql(
        "UPDATE _cache_metadata SET downloaded_at = ?, expires_at = ? WHERE resource_id = ?",
        [now - timedelta(days=downloaded_days_ago), now + timedelta(days=expires_in_days), resource_id],
    )


class TestDataCurrency:
    def test_fresh_data_passes_and_reports_download_time(self, cache):
        _store(cache, "t_stable", pd.DataFrame({"x": [1]}))
        result = validate(
            sql='SELECT * FROM "t_stable"',
            claim="x is 1.",
            cache=cache,
        )
        assert result.valid is True
        step = next(s for s in result.steps if "t_stable" in s)
        assert "downloaded 20" in step and "UTC" in step
        assert "fresh" in step
        assert "not a check against the live source" in step
        # I4: nothing claims the data "is stable" any more.
        assert not any("stable" in s.replace("t_stable", "") for s in result.steps)

    def test_stale_table_makes_a_matching_claim_unverifiable(self, cache):
        """I4: this used to PASS with "data is stable"."""
        _store(cache, "t_old", pd.DataFrame({"x": [1]}))
        _age_table(cache, "r1", downloaded_days_ago=90, expires_in_days=-60)

        result = validate(sql='SELECT * FROM "t_old"', claim="x is 1.", cache=cache)

        assert result.valid is None
        assert "stale" in result.summary
        step = next(s for s in result.steps if "t_old" in s)
        assert "(90 days ago)" in step
        assert "**stale**" in step
        assert 'refresh_cache(resource_id="r1")' in step

    def test_mismatch_on_stale_data_is_still_a_failure(self, cache):
        _store(cache, "t_old", pd.DataFrame({"x": [1]}))
        _age_table(cache, "r1", downloaded_days_ago=90, expires_in_days=-60)

        result = validate(sql='SELECT * FROM "t_old"', claim="x is 7.", cache=cache)

        assert result.valid is False
        assert "does not match" in result.summary

    def test_untracked_table_makes_a_matching_claim_unverifiable(self, cache):
        """A table with no cache record has no known age."""
        cache.execute_sql('CREATE TABLE "t_orphan" AS SELECT 1 AS x')

        result = validate(sql='SELECT * FROM "t_orphan"', claim="x is 1.", cache=cache)

        assert result.valid is None
        assert any("no cache record" in s for s in result.steps)

    def test_one_stale_table_in_a_join_is_enough(self, cache):
        _store(cache, "t_a", pd.DataFrame({"id": [1], "val": [10]}), resource_id="ra", dataset_id="dsa")
        _store(cache, "t_b", pd.DataFrame({"id": [1]}), resource_id="rb", dataset_id="dsb")
        _age_table(cache, "rb", downloaded_days_ago=40, expires_in_days=-10)

        result = validate(
            sql='SELECT "t_a".val FROM "t_a" JOIN "t_b" ON "t_a".id = "t_b".id', claim="val is 10.", cache=cache,
        )

        assert result.valid is None
        assert any("t_a" in s and "fresh" in s for s in result.steps)
        assert any("t_b" in s and "**stale**" in s for s in result.steps)

    def test_no_tables_does_not_block_a_pass(self, cache):
        result = validate(sql="SELECT 42 AS answer", claim="The answer is 42.", cache=cache)
        assert result.valid is True
        assert any("data currency not checked" in s for s in result.steps)

    def test_table_without_record(self, cache):
        from ontario_data.validate_results import _check_data_currency

        ok, steps = _check_data_currency(
            sql='SELECT * FROM "nonexistent_table"',
            cache=cache,
            query_started_at=0,
        )
        assert ok is False
        assert any("no cache record" in s for s in steps)

    def test_redownload_during_validation_is_reported(self, cache):
        from ontario_data.validate_results import _check_data_currency

        _store(cache, "t_new", pd.DataFrame({"x": [1]}))
        ok, steps = _check_data_currency(sql='SELECT * FROM "t_new"', cache=cache, query_started_at=0)
        assert ok is False
        assert any("re-downloaded while validating" in s for s in steps)

    def test_recent_download_reads_naturally(self, cache):
        import time

        from ontario_data.validate_results import _check_data_currency, _format_age

        _store(cache, "t_new", pd.DataFrame({"x": [1]}))
        ok, steps = _check_data_currency(sql='SELECT * FROM "t_new"', cache=cache, query_started_at=time.time() + 5)
        assert ok is True
        assert "(less than an hour ago)" in steps[0]
        assert [_format_age(h) for h in (1.0, 5.2, 47.0, 72.0)] == ["1 hour", "5 hours", "47 hours", "3 days"]

    async def test_tool_reports_unverifiable(self, cache):
        from ontario_data.tools.validation import validate_result

        _store(cache, "t_old", pd.DataFrame({"x": [1]}))
        _age_table(cache, "r1", downloaded_days_ago=90, expires_in_days=-60)

        text = await validate_result(sql='SELECT * FROM "t_old"', claim="x is 1.", ctx=make_mock_context(cache))

        assert text.startswith("**Validation: UNVERIFIABLE**")
        assert "**Check 2 — Data Currency:**" in text

    def test_join_covers_all_tables(self, cache):
        _store(cache, "t_a", pd.DataFrame({"id": [1], "val": [10]}),
               resource_id="ra", dataset_id="dsa")
        _store(cache, "t_b", pd.DataFrame({"id": [1], "name": ["foo"]}),
               resource_id="rb", dataset_id="dsb")
        result = validate(
            sql='SELECT * FROM "t_a" JOIN "t_b" ON "t_a".id = "t_b".id',
            claim="id 1 has val 10 and name is \"foo\".",
            cache=cache,
        )
        # Both tables are reported in the currency check
        currency_steps = result.steps[result.steps.index("**Check 2 — Data Currency:**"):]
        assert any("t_a" in s for s in currency_steps)
        assert any("t_b" in s for s in currency_steps)


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------


class TestEdgeCases:
    def test_oversized_claim(self, cache):
        _store(cache, "t_data", pd.DataFrame({"x": [1]}))
        long_claim = "x" * 11_000
        result = validate(
            sql='SELECT * FROM "t_data"',
            claim=long_claim,
            cache=cache,
        )
        assert result.valid is None
        assert "too long" in result.summary.lower()


# ---------------------------------------------------------------------------
# MCP tool wrapper
# ---------------------------------------------------------------------------


class TestValidateResultTool:
    @pytest.mark.asyncio
    async def test_tool_returns_string(self, cache):
        _store(cache, "t_tool", pd.DataFrame({
            "city": ["Ottawa"],
            "count": [200],
        }))
        from ontario_data.tools.validation import validate_result

        ctx = make_mock_context(cache)
        output = await validate_result(
            sql='SELECT * FROM "t_tool"',
            claim="Ottawa had 200 incidents.",
            ctx=ctx,
        )
        assert isinstance(output, str)
        assert "PASS" in output

    @pytest.mark.asyncio
    async def test_tool_fail(self, cache):
        _store(cache, "t_tool2", pd.DataFrame({
            "city": ["Ottawa"],
            "count": [200],
        }))
        from ontario_data.tools.validation import validate_result

        ctx = make_mock_context(cache)
        output = await validate_result(
            sql='SELECT * FROM "t_tool2"',
            claim="Ottawa had 999 incidents.",
            ctx=ctx,
        )
        assert "FAIL" in output

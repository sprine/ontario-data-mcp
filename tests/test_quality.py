"""Tests for the data-quality tools."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from ontario_data.staleness import as_utc, expected_update_days, parse_timestamp
from ontario_data.tools.quality import check_freshness


def _ctx_with_dataset(make_portal_context, **fields):
    client = AsyncMock()
    client.package_show.return_value = {"id": "ds1", "title": "Test", "resources": [], **fields}
    return make_portal_context(portal_clients={"ontario": client})


class TestTimestampHelpers:
    def test_naive_is_read_as_utc(self):
        dt = parse_timestamp("2024-01-15T10:30:00.123456")
        assert dt.tzinfo is not None
        assert dt.utcoffset() == timedelta(0)

    def test_z_suffix_and_offset(self):
        assert parse_timestamp("2024-01-15T10:30:00Z") == datetime(2024, 1, 15, 10, 30, tzinfo=timezone.utc)
        assert parse_timestamp("2024-01-15T06:30:00-04:00") == datetime(2024, 1, 15, 10, 30, tzinfo=timezone.utc)

    @pytest.mark.parametrize("value", ["", "   ", None, "not a date", 12345])
    def test_unparseable_is_none(self, value):
        assert parse_timestamp(value) is None

    def test_as_utc_keeps_aware_values(self):
        aware = datetime(2024, 1, 1, tzinfo=timezone(timedelta(hours=-5)))
        assert as_utc(aware) is aware

    @pytest.mark.parametrize("freq", ["monthly", "Monthly", " MONTHLY "])
    def test_frequency_lookup_is_normalised(self, freq):
        assert expected_update_days(freq) == 45

    @pytest.mark.parametrize("freq", ["unknown", "", None])
    def test_unknown_frequency(self, freq):
        assert expected_update_days(freq) is None


class TestCheckFreshness:
    @pytest.mark.asyncio
    async def test_timezone_less_timestamp_does_not_crash(self, make_portal_context):
        """B1: CKAN's metadata_modified has no offset; aware - naive raised TypeError."""
        modified = (datetime.now(timezone.utc) - timedelta(days=10, hours=1)).replace(tzinfo=None)
        ctx = _ctx_with_dataset(
            make_portal_context, metadata_modified=modified.isoformat(), update_frequency="daily",
        )
        result = await check_freshness(dataset_id="ontario:ds1", ctx=ctx)
        assert "**days_since_update:** 10" in result
        assert "**is_stale:** True" in result

    @pytest.mark.asyncio
    async def test_aware_timestamp_still_works(self, make_portal_context):
        modified = datetime.now(timezone.utc) - timedelta(days=1, hours=1)
        ctx = _ctx_with_dataset(
            make_portal_context,
            metadata_modified=modified.isoformat().replace("+00:00", "Z"),
            update_frequency="yearly",
        )
        result = await check_freshness(dataset_id="ontario:ds1", ctx=ctx)
        assert "**days_since_update:** 1" in result
        assert "**is_stale:** False" in result

    @pytest.mark.asyncio
    async def test_frequency_is_matched_case_insensitively(self, make_portal_context):
        modified = (datetime.now(timezone.utc) - timedelta(days=100)).replace(tzinfo=None)
        ctx = _ctx_with_dataset(
            make_portal_context, metadata_modified=modified.isoformat(), update_frequency=" Monthly",
        )
        result = await check_freshness(dataset_id="ontario:ds1", ctx=ctx)
        # 100 days against a 45-day monthly window; used to report is_stale: None.
        assert "**is_stale:** True" in result

    @pytest.mark.asyncio
    @pytest.mark.parametrize("modified", ["", None, "garbage"])
    async def test_missing_timestamp_gives_unknown(self, make_portal_context, modified):
        ctx = _ctx_with_dataset(
            make_portal_context, metadata_modified=modified, update_frequency="daily",
        )
        result = await check_freshness(dataset_id="ontario:ds1", ctx=ctx)
        assert "**days_since_update:** None" in result
        assert "**is_stale:** None" in result

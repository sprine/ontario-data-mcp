import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

from ontario_data.cache import CacheManager
from ontario_data.staleness import compute_expires_at, get_staleness_info, staleness_from_timestamps


class TestComputeExpiresAt:
    def test_daily(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, "daily")
        assert result == base + timedelta(days=2)

    def test_weekly(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, "weekly")
        assert result == base + timedelta(days=10)

    def test_monthly(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, "monthly")
        assert result == base + timedelta(days=45)

    def test_quarterly(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, "quarterly")
        assert result == base + timedelta(days=120)

    def test_yearly(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, "yearly")
        assert result == base + timedelta(days=400)

    def test_unknown_defaults_30(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, "unknown_freq")
        assert result == base + timedelta(days=30)

    def test_none_defaults_30(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, None)
        assert result == base + timedelta(days=30)

    def test_case_insensitive(self):
        base = datetime(2024, 1, 1, tzinfo=timezone.utc)
        result = compute_expires_at(base, "Daily")
        assert result == base + timedelta(days=2)


class TestIsStale:
    def test_stale_resource(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        # Insert old cached entry
        old_time = datetime.now(timezone.utc) - timedelta(days=60)
        cache.execute_sql(
            "INSERT INTO _cache_metadata (resource_id, table_name, downloaded_at) VALUES (?, ?, ?)",
            ["r1", "ds_test", old_time],
        )
        info = get_staleness_info(cache, "r1")
        assert info is not None
        assert info["is_stale"] is True

    def test_fresh_resource(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        # Insert recent cached entry with future expiry
        now = datetime.now(timezone.utc)
        future = now + timedelta(days=30)
        cache.execute_sql(
            "INSERT INTO _cache_metadata (resource_id, table_name, downloaded_at, expires_at) VALUES (?, ?, ?, ?)",
            ["r1", "ds_test", now, future],
        )
        info = get_staleness_info(cache, "r1")
        assert info is not None
        assert info["is_stale"] is False

    def test_uncached_resource(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        assert get_staleness_info(cache, "nonexistent") is None


class TestGetStalenessInfo:
    def test_returns_none_for_uncached(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        assert get_staleness_info(cache, "nonexistent") is None

    def test_returns_info_for_cached(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        now = datetime.now(timezone.utc)
        future = now + timedelta(days=30)
        cache.execute_sql(
            "INSERT INTO _cache_metadata (resource_id, table_name, downloaded_at, expires_at) VALUES (?, ?, ?, ?)",
            ["r1", "ds_test", now, future],
        )
        info = get_staleness_info(cache, "r1")
        assert info is not None
        assert info["resource_id"] == "r1"
        assert info["is_stale"] is False
        assert info["age_hours"] >= 0


class TestStalenessFromTimestamps:
    NOW = datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc)

    @staticmethod
    def _naive(*args):
        """A naive datetime, as DuckDB returns for TIMESTAMP columns."""
        return datetime(*args, tzinfo=timezone.utc).replace(tzinfo=None)

    def test_naive_timestamps_are_utc(self):
        info = staleness_from_timestamps(
            self._naive(2024, 6, 1, 6, 0), self._naive(2024, 6, 1, 11, 0), now=self.NOW,
        )
        assert info["is_stale"] is True
        assert info["age_hours"] == 6.0

    def test_aware_timestamps(self):
        info = staleness_from_timestamps(
            datetime(2024, 5, 31, 12, 0, tzinfo=timezone.utc),
            datetime(2024, 6, 2, tzinfo=timezone.utc),
            now=self.NOW,
        )
        assert info["is_stale"] is False
        assert info["age_hours"] == 24.0

    def test_missing_expiry_defaults_to_30_days(self):
        assert staleness_from_timestamps(self._naive(2024, 5, 15), None, now=self.NOW)["is_stale"] is False
        assert staleness_from_timestamps(self._naive(2024, 4, 1), None, now=self.NOW)["is_stale"] is True

    def test_no_download_time(self):
        assert staleness_from_timestamps(None, None) is None


_TZ_PROBE = """
import json, sys
from datetime import datetime, timedelta, timezone

import pandas

from ontario_data.cache import CacheManager
from ontario_data.staleness import get_staleness_info

# Offline, each INSTALL attempt costs half a second; LOAD alone is enough here.
CacheManager._install_extension = staticmethod(lambda conn, name: None)

cache = CacheManager(db_path=sys.argv[1])
cache.initialize()
cache.store_resource("r1", "ds1", "t_tz", pandas.DataFrame({"x": [1]}), "http://example.com")
out = {"fresh": get_staleness_info(cache, "r1")}

cache.update_expires_at("r1", datetime.now(timezone.utc) + timedelta(hours=2))
out["ahead"] = get_staleness_info(cache, "r1")["is_stale"]
cache.update_expires_at("r1", datetime.now(timezone.utc) - timedelta(hours=2))
out["behind"] = get_staleness_info(cache, "r1")["is_stale"]

tokyo = timezone(timedelta(hours=9))
cache.update_expires_at("r1", datetime(2030, 1, 1, 9, 0, tzinfo=tokyo))
out["converted"] = str(cache.get_resource_meta("r1")["expires_at"])

cache.store_dataset_metadata("ds1", {"id": "ds1"}, portal="ontario")
cached_at = cache.execute_sql("SELECT cached_at FROM _dataset_metadata")[0][0]
out["metadata_age_s"] = (
    datetime.now(timezone.utc) - cached_at.replace(tzinfo=timezone.utc)
).total_seconds()
print(json.dumps(out))
"""


class TestCacheTimestampsAreUTC:
    """Validator finding on B8: aware datetimes bound to TIMESTAMP columns were
    stored in the machine's local time but read back as UTC.

    DuckDB fixes its notion of the local zone once per process, so changing TZ
    with time.tzset() inside the test process does not reproduce the bug (it
    was tried: the tests passed against the broken code). The probe therefore
    runs in a child process started with TZ set.
    """

    @pytest.mark.parametrize("tz", ["America/Toronto", "Asia/Tokyo"])
    def test_staleness_is_independent_of_local_zone(self, tmp_path, tz):
        env = {**os.environ, "TZ": tz}
        proc = subprocess.run(
            [sys.executable, "-c", _TZ_PROBE, str(tmp_path / "tz.duckdb")],
            env=env, capture_output=True, text=True, timeout=120, check=False,
        )
        assert proc.returncode == 0, proc.stderr
        out = json.loads(proc.stdout.strip().splitlines()[-1])

        # Toronto used to report age_hours 5.0 (stale), Tokyo -9.0.
        assert abs(out["fresh"]["age_hours"]) <= 0.1
        assert out["fresh"]["is_stale"] is False
        assert out["ahead"] is False
        assert out["behind"] is True
        assert out["converted"] == "2030-01-01 00:00:00"
        assert abs(out["metadata_age_s"]) < 60


class TestUtcTimestampHelper:
    def test_aware_is_converted_to_naive_utc(self):
        from ontario_data.cache import utc_timestamp

        toronto = timezone(timedelta(hours=-5))
        result = utc_timestamp(datetime(2024, 1, 1, 7, 0, tzinfo=toronto))
        assert result.tzinfo is None
        assert (result.hour, result.day) == (12, 1)

    def test_naive_is_passed_through(self):
        from ontario_data.cache import utc_timestamp

        naive = datetime.now(timezone.utc).replace(tzinfo=None)
        assert utc_timestamp(naive) is naive

    def test_default_is_now(self):
        from ontario_data.cache import utc_timestamp

        now = utc_timestamp()
        assert now.tzinfo is None
        assert abs((datetime.now(timezone.utc).replace(tzinfo=None) - now).total_seconds()) < 5

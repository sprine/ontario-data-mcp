from __future__ import annotations

from datetime import datetime, timedelta, timezone

from ontario_data.cache import CacheManager

# Map CKAN update_frequency values to expected update intervals
FREQUENCY_DAYS = {
    "daily": 2,
    "weekly": 10,
    "monthly": 45,
    "quarterly": 120,
    "biannually": 200,
    "yearly": 400,
    "as_required": 365,
    "on_demand": 365,
}


def as_utc(dt: datetime) -> datetime:
    """Return *dt* as a timezone-aware datetime, reading a naive one as UTC.

    DuckDB TIMESTAMP columns and many portal timestamps (CKAN's
    ``metadata_modified``) carry no offset; both are UTC. Comparing them with
    ``datetime.now(timezone.utc)`` without this raises TypeError.
    """
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def parse_timestamp(value: object) -> datetime | None:
    """Parse an ISO-8601 timestamp (or pass a datetime through) as aware UTC.

    Returns None for anything that is missing or unparseable.
    """
    if isinstance(value, datetime):
        return as_utc(value)
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return as_utc(datetime.fromisoformat(value.strip().replace("Z", "+00:00")))
    except ValueError:
        return None


def expected_update_days(update_frequency: str | None) -> int | None:
    """Days within which a dataset with this update_frequency should have
    been updated, or None when the frequency is unknown. Case and surrounding
    whitespace are ignored ("Monthly " is "monthly")."""
    return FREQUENCY_DAYS.get((update_frequency or "").lower().strip())


def compute_expires_at(downloaded_at: datetime, update_frequency: str | None) -> datetime:
    """Map CKAN update_frequency (e.g. 'daily', 'monthly') to an expiry
    timestamp. Falls back to 30 days for unknown or missing frequencies."""
    days = expected_update_days(update_frequency) or 30  # default 30 days
    return downloaded_at + timedelta(days=days)


def staleness_from_timestamps(
    downloaded_at: datetime | None,
    expires_at: datetime | None,
    now: datetime | None = None,
) -> dict | None:
    """Staleness verdict for a cache entry from its two timestamps.

    The single place that compares cache timestamps with the clock. DuckDB
    hands TIMESTAMP values back as naive datetimes (stored as UTC); they are
    made aware here before any comparison. A missing expires_at defaults to
    30 days after download. Returns None when there is no download time.
    """
    if downloaded_at is None:
        return None

    now = now or datetime.now(timezone.utc)
    downloaded_at = as_utc(downloaded_at)

    if expires_at is None:
        # No expires_at set — compute default (30 days)
        expires_at = downloaded_at + timedelta(days=30)

    expires_at = as_utc(expires_at)

    return {
        "downloaded_at": str(downloaded_at),
        "expires_at": str(expires_at),
        "is_stale": now > expires_at,
        "age_hours": round((now - downloaded_at).total_seconds() / 3600, 1),
    }


def get_staleness_info(cache: CacheManager, resource_id: str) -> dict | None:
    """Get staleness information for a cached resource.

    Returns None if the resource is not cached.
    """
    meta = cache.get_resource_meta(resource_id)
    if meta is None:
        return None

    info = staleness_from_timestamps(meta["downloaded_at"], meta["expires_at"])
    if info is None:
        return None
    return {"resource_id": resource_id, **info}

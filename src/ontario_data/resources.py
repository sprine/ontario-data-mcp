from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import duckdb
from fastmcp import Context

from ontario_data.cache import quote_identifier
from ontario_data.portals import PORTALS
from ontario_data.server import mcp
from ontario_data.utils import get_cache, get_deps, get_lifespan_state, parse_portal_id, resolve_dataset


@mcp.resource("ontario://cache/index")
async def cache_index(ctx: Context) -> str:
    """List of all locally cached datasets with freshness info."""
    cache = get_cache(ctx)
    cached = await asyncio.to_thread(cache.list_cached)
    stats = await asyncio.to_thread(cache.get_stats)
    return json.dumps({
        "total_cached": stats["table_count"],
        "total_rows": stats["total_rows"],
        "total_size_mb": round(stats["total_size_bytes"] / (1024 * 1024), 2),
        "datasets": cached,
    }, indent=2)


# Portals update metadata (resources, "last modified") without notice, so a
# cached copy is only trusted for a day.
DATASET_METADATA_MAX_AGE = timedelta(hours=24)


@mcp.resource("ontario://dataset/{dataset_id}")
async def dataset_metadata(dataset_id: str, ctx: Context) -> str:
    """Full metadata for a specific dataset (supports prefixed IDs like toronto:abc).

    Served from the local cache when the cached copy is under 24 hours old;
    otherwise fetched from the portal again and re-cached.
    """
    cache = get_cache(ctx)
    _, bare_id = parse_portal_id(dataset_id, set(PORTALS.keys()))
    meta = await asyncio.to_thread(cache.get_dataset_metadata, bare_id, DATASET_METADATA_MAX_AGE)
    if not meta:
        _, _, meta = await resolve_dataset(ctx, dataset_id)
        canonical_id = meta.get("id", bare_id)
        await asyncio.to_thread(cache.store_dataset_metadata, canonical_id, meta)
        # Also store under the bare_id if it differs (e.g. slug vs UUID)
        # so future lookups by slug hit the cache
        if bare_id != canonical_id:
            await asyncio.to_thread(cache.store_dataset_metadata, bare_id, meta)
    return json.dumps(meta, indent=2, default=str)


@mcp.resource("ontario://portal/stats")
async def portal_stats(ctx: Context) -> str:
    """Overview statistics across all data portals."""
    configs = get_lifespan_state(ctx)["portal_configs"]
    portals = []
    for portal_key, config in configs.items():
        try:
            ckan, _ = get_deps(ctx, portal_key)
            result = await ckan.package_search(rows=0)
            total = result["count"]
            orgs = await ckan.organization_list(all_fields=True, include_dataset_count=True)
            top_orgs = sorted(orgs, key=lambda x: x.get("package_count", 0), reverse=True)[:5]
            portals.append({
                "portal": portal_key,
                "name": config.name,
                "total_datasets": total,
                "top_organizations": [
                    {"name": o["title"], "datasets": o.get("package_count", 0)}
                    for o in top_orgs
                ],
            })
        except Exception:  # noqa: BLE001 - an unreachable portal is listed with an error, not fatal
            portals.append({
                "portal": portal_key,
                "name": config.name,
                "error": "Could not fetch stats",
            })
    return json.dumps({"portals": portals}, indent=2)


@mcp.resource("ontario://schema/{table_name}")
async def schema_resource(table_name: str, ctx: Context) -> str:
    """Column schema, types, and sample values for a cached table."""
    cache = get_cache(ctx)
    not_found = json.dumps({"error": f"Table '{table_name}' not found in cache."})

    # table_name comes straight from the URI and these statements run on the
    # trusted (unsandboxed) connection, so only names the cache itself
    # recorded are accepted, and they are still quoted properly.
    def _read():
        if not cache.is_cached_table(table_name):
            return None
        table = quote_identifier(table_name)
        try:
            columns = cache.execute_sql_dict(f"DESCRIBE {table}")
        except duckdb.Error:
            return None
        try:
            samples = cache.execute_sql_dict(f"SELECT * FROM {table} LIMIT 3")
        except duckdb.Error:
            samples = []
        return columns, samples

    found = await asyncio.to_thread(_read)
    if found is None:
        return not_found
    columns, samples = found

    fields = []
    for col in columns:
        col_name = col.get("column_name", col.get("Field", ""))
        col_type = col.get("column_type", col.get("Type", ""))
        sample_vals = [str(row.get(col_name, "")) for row in samples if row.get(col_name) is not None]
        fields.append({
            "name": col_name,
            "type": col_type,
            "sample_values": sample_vals,
        })

    return json.dumps({"table_name": table_name, "columns": fields}, indent=2, default=str)


@mcp.resource("ontario://guides/duckdb-sql")
async def duckdb_sql_guide() -> str:
    """DuckDB SQL reference for Ontario open data analysis."""
    return json.dumps({
        "title": "DuckDB SQL Guide for Ontario Open Data",
        "reference": "https://duckdb.org/docs/sql/functions/overview",
        "tips": [
            "Use DATE_TRUNC and DATE_PART for time series analysis",
            "Use CORR, REGR_SLOPE, REGR_R2 for correlation analysis",
            "Use PIVOT/UNPIVOT for cross-tabulation",
            "Use LAG/LEAD window functions for period comparisons",
            "Common Ontario columns: _id, date, year, region, municipality",
            "SUMMARIZE <table> gives quick statistics for all columns",
            (
                "Text columns that are entirely numeric are cast to DOUBLE at download time; "
                "columns with markers like '<5' or leading zeros stay text — use TRY_CAST on those"
            ),
            "Values containing semicolons break query_cached — use LIKE patterns instead of exact matches",
            "Use SUM(quantity_column) not COUNT(*) when rows represent aggregated counts",
            "Column names may vary across resources in the same dataset (e.g. TotalEV vs Total EV)",
        ],
    }, indent=2)

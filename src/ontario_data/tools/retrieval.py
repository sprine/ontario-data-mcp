"""Retrieval and cache management tools.

These four tools own the local DuckDB cache lifecycle: download → inspect →
manage → refresh. They form the bridge between remote portal data and the
fast local SQL queries in querying.py.

Why a two-step download-then-query workflow instead of auto-caching?

An auto-caching query tool was considered (one call that downloads silently
if needed). Rejected because:
1. Downloads range from 2 seconds to 2 minutes and 50–500MB. The model
   should control when to pay that cost, not have it triggered implicitly.
2. SQL must reference the table name, which is only known after downloading.
   An auto-cache tool can't eliminate this — it just hides it, making the
   flow harder to debug when downloads fail or timeout.
3. Explicit download means the model sees row count, column list, and dtypes
   before writing SQL — reducing query errors from type assumptions.

The hint in download_resource always includes the ready-to-use SELECT
statement so the model can query immediately without a cache_info call.

Why separate cache tools instead of one "cache" tool with a mode parameter?

- ``download_resource`` — annotated READONLY although it writes the local
  cache. Deliberate: it makes no remote mutations, never replaces a table that
  is already cached, and the cache is this server's own, so clients that
  auto-approve read-only tools can download without a prompt each time.
  Cannot be merged with destructive ops.
- ``cache_info`` — zero-argument listing of what's cached. Different access
  pattern from ``cache_manage`` (which requires action + optional resource_id).
- ``cache_manage`` — DESTRUCTIVE (annotated). Kept separate from READONLY tools
  so MCP clients that auto-approve read-only tools don't accidentally clear data.
- ``refresh_cache`` — DESTRUCTIVE. Re-download operation that overwrites cached
  data. Separate from cache_manage to make intent explicit (refresh ≠ delete).
  Tables loaded by load_geodata (``geo_`` prefix) are refreshed through the
  geospatial loader, see download_for_table.
"""
from __future__ import annotations

import asyncio
import io
import logging
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote

import httpx
import pandas as pd
from fastmcp import Context

from ontario_data.cache import quote_identifier
from ontario_data.ckan_client import CKANClient
from ontario_data.formatting import md_response
from ontario_data.server import DESTRUCTIVE, READONLY, mcp
from ontario_data.staleness import compute_expires_at, get_staleness_info
from ontario_data.utils import (
    fetch_bounded,
    get_cache,
    get_deps,
    get_lifespan_state,
    infer_portal_from_table,
    is_arcgis_portal,
    make_table_name,
    parse_portal_id,
    resolve_resource_portal,
)

logger = logging.getLogger("ontario_data.retrieval")


def _read_csv_bytes(content: bytes) -> pd.DataFrame:
    """Read CSV bytes, falling back to latin-1 if the file isn't valid UTF-8."""
    try:
        return pd.read_csv(io.BytesIO(content), encoding="utf-8")
    except UnicodeDecodeError:
        return pd.read_csv(io.BytesIO(content), encoding="latin-1")


def _read_first_excel_sheet(content: bytes) -> pd.DataFrame:
    """Read the first sheet of a workbook into a DataFrame.

    One resource maps to one cached table, so only the first sheet is loaded.
    The names of any other sheets travel with the frame (see
    skipped_sheets_fields) so the response can say what was left out instead
    of dropping it silently.
    """
    with pd.ExcelFile(io.BytesIO(content)) as book:
        names = list(book.sheet_names)
        df = book.parse(names[0]) if names else pd.DataFrame()
    if len(names) > 1:
        df.attrs["excel_sheets"] = {"loaded": str(names[0]), "skipped": [str(n) for n in names[1:]]}
    return df


def skipped_sheets_fields(df: pd.DataFrame) -> dict[str, Any]:
    """md_response fields naming the workbook sheets that were not loaded.

    Empty unless the download was a workbook with more than one sheet.
    """
    info = df.attrs.get("excel_sheets")
    if not info:
        return {}
    return {
        "excel_sheets": {
            "loaded": info["loaded"],
            "not_loaded": info["skipped"],
            "note": (
                "Only the first sheet of this workbook was loaded. If the data "
                "you need is on another sheet, it is not in this table."
            ),
        }
    }


_TABULAR_FORMATS = frozenset({"CSV", "TXT", "XLS", "XLSX", "JSON", "GEOJSON"})


def _parse_tabular_bytes(content: bytes, fmt: str) -> pd.DataFrame:
    """Parse a downloaded file (one of _TABULAR_FORMATS) into a DataFrame."""
    if fmt in ("CSV", "TXT"):
        return _read_csv_bytes(content)
    if fmt in ("XLS", "XLSX"):
        return _read_first_excel_sheet(content)
    if fmt == "JSON":
        return pd.read_json(io.BytesIO(content))
    if fmt == "GEOJSON":
        import geopandas as gpd
        gdf = gpd.read_file(io.BytesIO(content))
        df = pd.DataFrame(gdf)
        if "geometry" in df.columns:
            df["geometry_wkt"] = gdf["geometry"].apply(lambda g: g.wkt if g else None)
            df = df.drop(columns=["geometry"])
        return df
    raise ValueError(f"Unsupported format for tabular import: {fmt}")


def _records_to_frame(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Datastore records as a DataFrame, without CKAN's internal `_id`-style columns."""
    df = pd.DataFrame(records)
    internal_cols = [c for c in df.columns if c.startswith("_")]
    return df.drop(columns=internal_cols, errors="ignore")


async def _download_resource_data(
    ckan: CKANClient,
    resource_id: str,
    http_client: httpx.AsyncClient,
) -> tuple[pd.DataFrame, dict[str, Any], dict[str, Any]]:
    """Fetch resource data, preferring the CKAN datastore (structured API)
    and falling back to direct file download for CSV/XLSX/JSON/GeoJSON."""
    resource = await ckan.resource_show(resource_id)
    dataset_id = resource.get("package_id")
    dataset = await ckan.package_show(dataset_id) if dataset_id else {}

    fmt = (resource.get("format") or "").upper()
    url = resource.get("url", "")

    # Try datastore first (structured data)
    if resource.get("datastore_active"):
        result = await ckan.datastore_search_all(resource_id)
        df = await asyncio.to_thread(_records_to_frame, result["records"])
        if result.get("truncated"):
            # Travels with the frame so every caller (tool, CLI, refresh) can
            # report it; see truncation_warning().
            df.attrs["truncated"] = {"rows": len(df), "total": result.get("total")}
        return df, resource, dataset

    if not url:
        raise ValueError(f"Resource '{resource_id}' has no download URL and datastore is inactive")

    # Download file directly using shared client with extended timeout
    content = await fetch_bounded(http_client, url)

    if fmt not in _TABULAR_FORMATS:
        raise ValueError(f"Unsupported format for tabular import: {fmt}. URL: {url}")

    # Parsing a large file takes seconds; do it off the event loop.
    df = await asyncio.to_thread(_parse_tabular_bytes, content, fmt)
    return df, resource, dataset


def truncation_warning(df: pd.DataFrame) -> str | None:
    """Message for a download that did not get every row, else None."""
    info = df.attrs.get("truncated")
    if not info:
        return None
    total = info.get("total")
    of_total = f" of {total:,}" if isinstance(total, int) and total > info["rows"] else ""
    return (
        f"TRUNCATED DOWNLOAD: only {info['rows']:,}{of_total} rows were retrieved "
        f"from the portal's datastore (row cap {CKANClient.MAX_RECORDS:,}). "
        f"This table is incomplete: counts, sums and 'not found' results from it "
        f"are unreliable. Use query_resource or sql_query for exact answers."
    )


async def _download_arcgis_resource_data(
    client,
    resource_id: str,
    http_client: httpx.AsyncClient,
) -> tuple[pd.DataFrame, dict[str, Any], dict[str, Any]]:
    """Fetch ArcGIS Hub resource data via Downloads API (bulk CSV)."""
    dataset = await client.package_show(resource_id)

    csv_url = await client.get_download_url(resource_id, fmt="csv")
    if csv_url:
        df = await asyncio.to_thread(_read_csv_bytes, await fetch_bounded(http_client, csv_url))
        resource_meta = {
            "id": resource_id,
            "package_id": resource_id,
            "format": "CSV",
            "url": csv_url,
            "datastore_active": False,
        }
        return df, resource_meta, dataset

    # package_show may resolve the requested ID to a different layer.
    dataset_id = quote(dataset.get("id") or resource_id, safe="")
    raise ValueError(
        f"No CSV download available for dataset '{resource_id}'. "
        f"Open the dataset on its portal: {client.base_url}/datasets/{dataset_id}/explore"
    )


def _type_conversion_fields(type_notes: list[dict] | None) -> dict[str, Any]:
    """md_response fields describing store_resource's type decisions.

    Empty when there is nothing to report, so the common case adds no noise.
    """
    if not type_notes:
        return {}
    return {"type_conversions": type_notes}


async def download_for_table(
    client,
    resource_id: str,
    table_name: str,
    http_client: httpx.AsyncClient,
    *,
    arcgis: bool,
) -> tuple[pd.DataFrame, dict[str, Any], dict[str, Any]]:
    """Re-fetch the data behind an existing cache table, the way it was
    first loaded.

    ``geo_`` tables come from load_geodata and must be rebuilt by the
    geospatial loader (WKT, geometry_type and crs columns; SHP/KML support);
    the tabular downloader cannot read those formats. Used by refresh_cache
    and the ``cache refresh`` CLI command.
    """
    if table_name.startswith("geo_"):
        from ontario_data.tools.geospatial import download_geo_resource_data

        return await download_geo_resource_data(client, resource_id, http_client)
    if arcgis:
        return await _download_arcgis_resource_data(client, resource_id, http_client)
    return await _download_resource_data(client, resource_id, http_client)


@mcp.tool(annotations=READONLY)
async def download_resource(
    resource_id: str,
    ctx: Context = None,
) -> str:
    """Download a dataset resource and cache it locally in DuckDB for fast querying.

    Supports CSV, XLSX, JSON, and datastore-active resources. Only the first
    sheet of an Excel workbook is loaded; the response names any other sheets
    under excel_sheets.
    If already cached, returns staleness info so you can decide whether to refresh.
    Writes only to the local cache; nothing changes on the portal.
    Text columns whose values are all numeric are cast to DOUBLE. A column that
    also holds markers such as "<5" or "n/a", or codes with leading zeros, stays
    text so nothing is lost; the response lists every such decision under
    type_conversions.

    Workflow: search_datasets → get_dataset_info → download_resource → query_cached.

    Args:
        resource_id: Prefixed resource ID (e.g. "toronto:abc123") or bare ID
    """
    configs = get_lifespan_state(ctx)["portal_configs"]
    portal, bare_id = parse_portal_id(resource_id, set(configs.keys()))

    cache = get_cache(ctx)

    def _cached_entry():
        if not cache.is_cached(bare_id):
            return None
        return cache.get_table_name(bare_id), cache.get_resource_meta(bare_id), get_staleness_info(cache, bare_id)

    entry = await asyncio.to_thread(_cached_entry)
    if entry:
        table_name, meta, staleness = entry
        return md_response(
            status="already_cached",
            table_name=table_name,
            row_count=meta["row_count"],
            downloaded_at=str(meta["downloaded_at"]),
            staleness=staleness,
            hint=(
                f"Ready to query: SELECT * FROM {quote_identifier(table_name)} LIMIT 10. "
                "Use refresh_cache(resource_id=...) to re-download."
            ),
            **_type_conversion_fields(meta.get("type_warnings")),
        )

    if not portal:
        portal, bare_id = await resolve_resource_portal(ctx, resource_id)

    ckan, _ = get_deps(ctx, portal)

    await ctx.report_progress(0, 100, "Downloading resource...")

    http_client = get_lifespan_state(ctx)["http_client"]
    if is_arcgis_portal(ctx, portal):
        df, resource, dataset = await _download_arcgis_resource_data(ckan, bare_id, http_client)
    else:
        df, resource, dataset = await _download_resource_data(ckan, bare_id, http_client)

    await ctx.report_progress(70, 100, "Storing in DuckDB...")

    table_name = make_table_name(dataset.get("name", ""), bare_id, portal=portal)
    type_notes = await asyncio.to_thread(
        cache.store_resource,
        resource_id=bare_id,
        dataset_id=dataset.get("id", ""),
        table_name=table_name,
        df=df,
        source_url=resource.get("url", ""),
    )
    await asyncio.to_thread(
        cache.store_dataset_metadata,
        dataset.get("id", ""),
        dataset,
        portal=portal,
    )

    # Set staleness expiry based on update frequency
    update_freq = dataset.get("update_frequency")
    expires_at = compute_expires_at(datetime.now(timezone.utc), update_freq)
    await asyncio.to_thread(cache.update_expires_at, bare_id, expires_at)

    await ctx.report_progress(100, 100, "Done")

    warning = truncation_warning(df)
    return md_response(
        **({"warning": f"**{warning}**"} if warning else {}),
        status="downloaded_truncated" if warning else "downloaded",
        table_name=table_name,
        row_count=len(df),
        columns=list(df.columns),
        dtypes={col: str(dtype) for col, dtype in df.dtypes.items()},
        hint=f"Use query_cached tool with SQL like: SELECT * FROM {quote_identifier(table_name)} LIMIT 10",
        **_type_conversion_fields(type_notes),
        **skipped_sheets_fields(df),
    )


@mcp.tool(annotations=READONLY)
async def cache_info(ctx: Context = None) -> str:
    """Get cache statistics and list all cached datasets.

    Returns size, table count, and details for every cached resource.
    """
    cache = get_cache(ctx)

    def _read():
        cached = cache.list_cached()
        return cache.get_stats(), [(c, get_staleness_info(cache, c["resource_id"])) for c in cached]

    stats, cached = await asyncio.to_thread(_read)

    # Add staleness info for each cached resource
    items = []
    for c, staleness in cached:
        size_bytes = c.get("size_bytes", 0) or 0
        items.append({
            "table_name": c["table_name"],
            "resource_id": c["resource_id"],
            "dataset_id": c["dataset_id"],
            "row_count": c["row_count"],
            "size_bytes": size_bytes,
            "size_mb": round(size_bytes / (1024 * 1024), 2),
            "downloaded_at": c["downloaded_at"],
            "is_stale": staleness["is_stale"] if staleness else None,
        })

    return md_response(
        **stats,
        total_size_mb=round(stats["total_size_bytes"] / (1024 * 1024), 2),
        datasets=items,
    )


@mcp.tool(annotations=DESTRUCTIVE)
async def cache_manage(
    action: str,
    resource_id: str | None = None,
    ctx: Context = None,
) -> str:
    """Manage the local DuckDB cache: remove or clear cached data.

    Args:
        action: One of "remove" (single resource) or "clear" (all)
        resource_id: Required for "remove" action. Prefixed or bare ID accepted.
    """
    cache = get_cache(ctx)

    if action == "remove":
        if not resource_id:
            raise ValueError("resource_id is required for 'remove' action")
        configs = get_lifespan_state(ctx)["portal_configs"]
        _, bare_id = parse_portal_id(resource_id, set(configs.keys()))
        removed = await asyncio.to_thread(cache.remove_resource, bare_id)
        if not removed:
            return md_response(
                status="not_cached",
                resource_id=bare_id,
                detail="Nothing was removed: this resource is not in the cache. Use cache_info to list what is.",
            )
        return md_response(status="removed", resource_id=bare_id)

    elif action == "clear":
        count = len(await asyncio.to_thread(cache.list_cached))
        await asyncio.to_thread(cache.remove_all)
        return md_response(status="cleared", removed_count=count)

    else:
        raise ValueError(f"Invalid action '{action}'. Use 'remove' or 'clear'.")


@mcp.tool(annotations=DESTRUCTIVE)
async def refresh_cache(
    resource_id: str | None = None,
    ctx: Context = None,
) -> str:
    """Re-download cached resources to get the latest data.

    Args:
        resource_id: Specific resource to refresh (prefixed or bare ID), or omit to refresh all
    """
    cache = get_cache(ctx)
    cached = await asyncio.to_thread(cache.list_cached)

    bare_id = None
    if resource_id:
        configs = get_lifespan_state(ctx)["portal_configs"]
        _, bare_id = parse_portal_id(resource_id, set(configs.keys()))
        cached = [c for c in cached if c["resource_id"] == bare_id]
        if not cached:
            raise ValueError(f"Resource {bare_id} not found in cache")

    http_client = get_lifespan_state(ctx)["http_client"]
    results = []
    truncated: list[str] = []
    for i, item in enumerate(cached):
        await ctx.report_progress(i, len(cached), f"Refreshing {item['table_name']}...")
        try:
            portal = infer_portal_from_table(item["table_name"])

            ckan, _ = get_deps(ctx, portal)
            df, _, dataset = await download_for_table(
                ckan, item["resource_id"], item["table_name"], http_client,
                arcgis=is_arcgis_portal(ctx, portal),
            )
            await asyncio.to_thread(
                cache.store_resource,
                resource_id=item["resource_id"],
                dataset_id=item["dataset_id"],
                table_name=item["table_name"],
                df=df,
                source_url=item["source_url"],
            )
            update_freq = dataset.get("update_frequency")
            expires_at = compute_expires_at(datetime.now(timezone.utc), update_freq)
            await asyncio.to_thread(cache.update_expires_at, item["resource_id"], expires_at)
            warning = truncation_warning(df)
            if warning:
                truncated.append(f"{item['resource_id']}: {warning}")
            results.append({
                "resource_id": item["resource_id"],
                "status": "refreshed_truncated" if warning else "refreshed",
                "new_row_count": len(df),
                "detail": "incomplete - see warning" if warning else "",
            })
        except Exception as e:  # noqa: BLE001 - one failing resource must not abort the batch
            # Same keys as the success rows: md_response builds the table
            # header from the first row, so a differing "error" key vanished
            # whenever a successful refresh came first.
            results.append({
                "resource_id": item["resource_id"],
                "status": "error",
                "new_row_count": None,
                "detail": str(e),
            })

    if truncated:
        return md_response(warning=[f"**{w}**" for w in truncated], refreshed=results)
    return md_response(refreshed=results)

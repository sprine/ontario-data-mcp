"""Geospatial tools: load and query geographic datasets.

These three tools handle the spatial data workflow separately from the tabular
workflow in retrieval.py and querying.py, for structural reasons.

Why separate from the main retrieval/query tools?

- ``load_geodata`` — downloads SHP, KML, and GeoJSON resources and stores them
  with spatial column handling (geometry_wkt, spatial index). Kept separate from
  ``download_resource`` because: (1) it requires geopandas which may not be
  installed, (2) it uses a different table prefix (geo_ vs ds_) so spatial tables
  are distinguishable in cache listings, (3) it has different format handling
  (ZIP extraction, reprojection to EPSG:4326). Merging into download_resource would
  make that tool conditionally depend on geopandas and add spatial branching to
  a tool that non-spatial users never need.
- ``spatial_query`` — runs point-in-polygon, bounding-box, and radius queries
  against geo-cached tables using DuckDB spatial extension. Kept separate from
  ``query_cached`` because: (1) it constructs the spatial SQL for the model so
  the model doesn't need to know DuckDB spatial syntax; (2) it validates that
  the spatial extension is available and gives a clear error if not; (3) it
  accepts geographic parameters (lat/lng, radius_km, bbox) rather than raw SQL.
- ``list_geo_datasets`` — searches specifically for datasets with spatial resource
  formats (SHP, KML, GeoJSON) on the CKAN portals. ArcGIS Hub portals cannot
  be filtered by resource format, so they are not searched and the response
  says so. Kept separate from ``search_datasets``
  because spatial format filtering requires awareness of which format strings
  indicate geographic data — the model would need to know to pass
  resource_format="SHP" OR "KML" OR "GEOJSON" etc. to search_datasets, and
  would still miss WMS/WFS service endpoints.

Consolidation considered and rejected: merging load_geodata into spatial_query
(auto-load on first query) would hide the geopandas import error until query
time, and would lose the explicit "did this load correctly?" confirmation step
that is useful for large shapefiles that may fail mid-parse.
"""
from __future__ import annotations

import asyncio
import io
import logging
import os
import zipfile

import duckdb
from fastmcp import Context

from ontario_data.cache import quote_identifier
from ontario_data.formatting import format_records, format_skipped_portals, md_response
from ontario_data.server import READONLY, mcp
from ontario_data.utils import (
    MAX_DOWNLOAD_BYTES,
    DownloadTooLargeError,
    FiltersNotSupportedError,
    SpatialExtensionError,
    arcgis_guard,
    fan_out,
    fetch_bounded,
    get_cache,
    get_deps,
    get_lifespan_state,
    is_arcgis_portal,
    make_geo_table_name,
    parse_portal_id,
    require_cached,
    resolve_resource_portal,
)

logger = logging.getLogger("ontario_data.geospatial")

# Caps for zipped shapefiles. The download itself is already limited to
# MAX_DOWNLOAD_BYTES by fetch_bounded, but a small archive can declare (and
# inflate to) far more than that. Shapefile components compress a few times
# over at most, so 4x the download cap leaves room for every legitimate
# archive while still bounding disk use. A shapefile bundle is a handful of
# files; 1,000 members is far beyond any real one.
MAX_ZIP_EXTRACTED_BYTES = 4 * MAX_DOWNLOAD_BYTES
MAX_ZIP_MEMBERS = 1000


def _extract_zip_safely(
    content: bytes,
    dest_dir: str,
    *,
    max_bytes: int | None = None,
    max_members: int | None = None,
) -> None:
    """Extract a zip archive into dest_dir, refusing unsafe archives.

    Checked before anything is written: the member count, the total
    uncompressed size the archive declares (zipfile never writes more than
    the declared size of a member), and that no member escapes dest_dir.
    """
    max_bytes = MAX_ZIP_EXTRACTED_BYTES if max_bytes is None else max_bytes
    max_members = MAX_ZIP_MEMBERS if max_members is None else max_members
    root = os.path.realpath(dest_dir)
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        infos = zf.infolist()
        if len(infos) > max_members:
            raise DownloadTooLargeError(
                f"Zip archive has {len(infos):,} entries, over the {max_members:,} entry limit."
            )
        total = sum(info.file_size for info in infos)
        if total > max_bytes:
            raise DownloadTooLargeError(
                f"Zip archive would extract to {total / 1e6:.0f} MB, over the "
                f"{max_bytes / 1e6:.0f} MB cap "
                f"(set ONTARIO_DATA_MAX_DOWNLOAD_MB to raise it)."
            )
        for info in infos:
            dest = os.path.realpath(os.path.join(root, info.filename))
            if not dest.startswith(root + os.sep) and dest != root:
                raise ValueError(f"Zip entry '{info.filename}' would extract outside target directory")
        zf.extractall(root)


def _parse_geo_bytes(content: bytes, fmt: str):
    """Parse downloaded bytes of a geospatial resource into a GeoDataFrame."""
    import geopandas as gpd

    if fmt == "GEOJSON":
        return gpd.read_file(io.BytesIO(content), driver="GeoJSON")
    if fmt == "KML":
        return gpd.read_file(io.BytesIO(content), driver="KML")
    if fmt == "ZIP" or (fmt == "SHP" and content[:4] == b"PK\x03\x04"):
        import tempfile
        with tempfile.TemporaryDirectory() as tmpdir:
            _extract_zip_safely(content, tmpdir)
            return gpd.read_file(tmpdir)
    raise ValueError(f"Unsupported geospatial format: {fmt}")


def _to_lon_lat(gdf):
    """Reproject a GeoDataFrame to EPSG:4326 (longitude/latitude) if needed.

    spatial_query takes latitude/longitude and compares them with the stored
    coordinates directly, so everything in the cache must be lon/lat. Ontario
    shapefiles are very often in a projected CRS (UTM, MTM, Lambert) whose
    coordinates are metres.

    Returns ``(gdf, original_crs, warning)``. With no CRS information the
    data is left as it is and a warning says so.
    """
    crs = getattr(gdf, "crs", None)
    if crs is None:
        warning = (
            "The source has no coordinate reference system information. "
            "Coordinates were stored unchanged and are assumed to be "
            "longitude/latitude (EPSG:4326); spatial_query results are wrong if they are not."
        )
        if "geometry" in gdf.columns and len(gdf):
            minx, miny, maxx, maxy = gdf.total_bounds
            if not (-180 <= minx <= maxx <= 180 and -90 <= miny <= maxy <= 90):
                warning += (
                    " The coordinate values are outside the longitude/latitude range, "
                    "so this data is almost certainly in a projected CRS."
                )
        return gdf, None, warning

    original = crs.to_string()
    # OGC:CRS84 is WGS 84 in lon/lat order — what EPSG:4326 means here too.
    if crs.to_epsg() == 4326 or original.upper() == "OGC:CRS84":
        return gdf, original, None
    return gdf.to_crs(epsg=4326), original, None


def _geo_frame_to_table(gdf):
    """Turn a GeoDataFrame into the plain DataFrame stored in DuckDB.

    Coordinates are reprojected to EPSG:4326 first (see _to_lon_lat).
    Geometry becomes WKT text (geometry_wkt) plus geometry_type and crs
    columns. Summary facts for the tool response go in ``df.attrs["geo"]``:
    bounds, crs (as stored), original_crs (as published) and any warning.
    """
    import pandas as pd

    gdf, original_crs, warning = _to_lon_lat(gdf)
    crs = "EPSG:4326" if original_crs else None
    df = gdf.copy()
    bounds = None
    if "geometry" in df.columns:
        df["geometry_wkt"] = df["geometry"].apply(lambda g: g.wkt if g else None)
        df["geometry_type"] = df["geometry"].apply(lambda g: g.geom_type if g else None)
        if crs:
            df["crs"] = crs
        minx, miny, maxx, maxy = gdf.total_bounds
        bounds = {"minx": minx, "miny": miny, "maxx": maxx, "maxy": maxy}
        df = df.drop(columns=["geometry"])
    df = pd.DataFrame(df)
    df.attrs["geo"] = {
        "bounds": bounds,
        "crs": crs,
        "original_crs": original_crs,
        "warning": warning,
    }
    return df


async def download_geo_resource_data(ckan, resource_id: str, http_client):
    """Fetch and parse a geospatial resource (SHP/ZIP, KML, GeoJSON).

    The geospatial counterpart of retrieval._download_resource_data, with the
    same ``(df, resource, dataset)`` result, so load_geodata and refresh_cache
    (tool and CLI) build ``geo_`` tables the same way.
    """
    resource = await ckan.resource_show(resource_id)
    dataset_id = resource.get("package_id", "")
    dataset = await ckan.package_show(dataset_id) if dataset_id else {}
    fmt = (resource.get("format") or "").upper()
    url = resource.get("url", "")

    if not url:
        raise ValueError(f"Resource '{resource_id}' has no download URL")

    content = await fetch_bounded(http_client, url)
    # Parsing and reprojecting is CPU-bound; keep it off the event loop.
    df = await asyncio.to_thread(lambda: _geo_frame_to_table(_parse_geo_bytes(content, fmt)))
    return df, resource, dataset


@mcp.tool(annotations=READONLY)
async def load_geodata(
    resource_id: str,
    force_refresh: bool = False,
    ctx: Context = None,
) -> str:
    """Download and cache a geospatial resource (SHP, KML, GeoJSON) into DuckDB with spatial support.

    Coordinates are reprojected to longitude/latitude (EPSG:4326) so that
    spatial_query works; the response reports the original CRS, and warns when
    the source declares none.

    Writes only to the local cache; nothing changes on the portal. The tool is
    annotated read-only on purpose (see the README), although force_refresh
    replaces this resource's own cached geo_ table.

    Args:
        resource_id: Prefixed resource ID (e.g. "toronto:abc123") or bare ID
        force_refresh: Re-download even if cached
    """
    configs = get_lifespan_state(ctx)["portal_configs"]
    portal, bare_id = parse_portal_id(resource_id, set(configs.keys()))

    if portal and is_arcgis_portal(ctx, portal):
        return arcgis_guard(
            resource_id,
            alternative=f"download_resource(resource_id='{resource_id}') for CSV data, or access the portal directly",
        )

    cache = get_cache(ctx)

    if not force_refresh and await asyncio.to_thread(cache.is_cached, bare_id):
        table_name = await asyncio.to_thread(cache.get_table_name, bare_id)
        return md_response(status="already_cached", table_name=table_name)

    if not portal:
        portal, bare_id = await resolve_resource_portal(ctx, resource_id)

    ckan, _ = get_deps(ctx, portal)

    await ctx.report_progress(0, 100, "Downloading geospatial data...")

    http_client = get_lifespan_state(ctx)["http_client"]
    df, resource, dataset = await download_geo_resource_data(ckan, bare_id, http_client)
    geo = df.attrs.get("geo", {})

    await ctx.report_progress(80, 100, "Storing in DuckDB...")

    table_name = make_geo_table_name(dataset.get("name", ""), bare_id, portal=portal)

    await asyncio.to_thread(
        cache.store_resource,
        resource_id=bare_id,
        dataset_id=resource.get("package_id", ""),
        table_name=table_name,
        df=df,
        source_url=resource.get("url", ""),
    )

    await ctx.report_progress(100, 100, "Done")

    return md_response(
        **({"warning": f"**{geo['warning']}**"} if geo.get("warning") else {}),
        status="loaded",
        table_name=table_name,
        row_count=len(df),
        columns=list(df.columns),
        geometry_types=df["geometry_type"].unique().tolist() if "geometry_type" in df.columns else [],
        bounds=geo.get("bounds"),
        crs=geo.get("crs"),
        original_crs=geo.get("original_crs"),
        hint=f"Query with: SELECT * FROM {quote_identifier(table_name)} LIMIT 10",
    )


@mcp.tool(annotations=READONLY)
async def spatial_query(
    resource_id: str,
    operation: str,
    latitude: float | None = None,
    longitude: float | None = None,
    radius_km: float | None = None,
    bbox: list[float] | None = None,
    limit: int = 100,
    ctx: Context = None,
) -> str:
    """Run spatial queries against cached geospatial data.

    Args:
        resource_id: Resource ID (must be cached via load_geodata)
        operation: "contains_point", "within_bbox", or "within_radius"
        latitude: Latitude for point queries (-90 to 90)
        longitude: Longitude for point queries (-180 to 180)
        radius_km: Radius in kilometers (for within_radius, must be > 0)
        bbox: Bounding box as [min_lng, min_lat, max_lng, max_lat] (for within_bbox)
        limit: Max results
    """
    # Clamp limit to a safe range — negative values (e.g. -1) would bypass
    # the intended cap in DuckDB, and very large values could exhaust memory.
    limit = max(1, min(limit, 10_000))

    # Validate the request before looking at the cache or the spatial
    # extension: a bad coordinate is the caller's mistake and should be
    # reported as such whether or not the extension happens to be installed.
    if latitude is not None and not (-90 <= latitude <= 90):
        raise ValueError(f"Latitude {latitude} out of range. Must be between -90 and 90.")
    if longitude is not None and not (-180 <= longitude <= 180):
        raise ValueError(f"Longitude {longitude} out of range. Must be between -180 and 180.")
    if radius_km is not None and radius_km <= 0:
        raise ValueError(f"Radius must be positive, got {radius_km}.")
    if bbox is not None:
        if len(bbox) != 4:
            raise ValueError(f"Bounding box must have 4 values [min_lng, min_lat, max_lng, max_lat], got {len(bbox)}.")
        if not (-180 <= bbox[0] <= 180 and -180 <= bbox[2] <= 180):
            raise ValueError("Bounding box longitudes out of range (-180 to 180).")
        if not (-90 <= bbox[1] <= 90 and -90 <= bbox[3] <= 90):
            raise ValueError("Bounding box latitudes out of range (-90 to 90).")

    has_point = latitude is not None and longitude is not None
    required_present = {
        "contains_point": has_point,
        "within_radius": has_point and radius_km is not None,
        "within_bbox": bool(bbox),
    }
    if not required_present.get(operation, False):
        raise ValueError(
            f"Invalid operation '{operation}' or missing parameters. "
            f"Valid: contains_point (lat, lng), within_radius (lat, lng, radius_km), within_bbox (bbox)"
        )

    cache = get_cache(ctx)
    table_name = await asyncio.to_thread(require_cached, cache, resource_id)
    table = quote_identifier(table_name)

    if not cache.has_spatial_extension:
        raise SpatialExtensionError(
            "DuckDB spatial extension is not available. "
            "Spatial queries require the spatial extension to be installed."
        )

    if operation == "contains_point":
        sql = f"""
            SELECT *, ST_Distance(
                ST_GeomFromText(geometry_wkt),
                ST_Point(?, ?)
            ) as distance
            FROM {table}
            WHERE geometry_wkt IS NOT NULL
            AND ST_Contains(ST_GeomFromText(geometry_wkt), ST_Point(?, ?))
            LIMIT {limit}
        """
        params = [longitude, latitude, longitude, latitude]
    elif operation == "within_radius":
        import math
        # Haversine-based radius query (correct at all latitudes).
        # Use a degree bounding box as a cheap pre-filter, with cosine
        # correction so the longitude band isn't ~40% too narrow at Ontario latitudes.
        lat_delta = radius_km / 111.0
        cos_lat = math.cos(math.radians(latitude))
        lon_delta = radius_km / (111.0 * cos_lat) if cos_lat > 0.01 else 360.0
        sql = f"""
            WITH centroid AS (
                SELECT ST_Centroid(ST_GeomFromText(geometry_wkt)) AS c, *
                FROM {table}
                WHERE geometry_wkt IS NOT NULL
                  AND ST_Y(ST_Centroid(ST_GeomFromText(geometry_wkt)))
                      BETWEEN ? - ? AND ? + ?
                  AND ST_X(ST_Centroid(ST_GeomFromText(geometry_wkt)))
                      BETWEEN ? - ? AND ? + ?
            )
            SELECT * EXCLUDE (c),
                   2 * 6371 * ASIN(SQRT(
                       POWER(SIN(RADIANS(ST_Y(c) - ?) / 2), 2) +
                       COS(RADIANS(?)) * COS(RADIANS(ST_Y(c))) *
                       POWER(SIN(RADIANS(ST_X(c) - ?) / 2), 2)
                   )) AS distance_km
            FROM centroid
            WHERE distance_km <= ?
            ORDER BY distance_km
            LIMIT {limit}
        """
        params = [
            latitude, lat_delta, latitude, lat_delta,   # lat bbox
            longitude, lon_delta, longitude, lon_delta,  # lon bbox
            latitude, latitude, longitude,               # haversine
            radius_km,                                   # final filter
        ]
    else:  # within_bbox
        sql = f"""
            SELECT *
            FROM {table}
            WHERE geometry_wkt IS NOT NULL
            AND ST_Intersects(
                ST_GeomFromText(geometry_wkt),
                ST_MakeEnvelope(?, ?, ?, ?)
            )
            LIMIT {limit}
        """
        params = list(bbox)

    def _run() -> str:
        records = cache.execute_sql_dict(sql, params=params)

        if not records:
            # Provide context when no results found
            parts = [format_records(records, row_count=0)]
            try:
                total = cache.execute_sql(f'SELECT COUNT(*) FROM {table} WHERE geometry_wkt IS NOT NULL')[0][0]
                if total > 0:
                    context = "No features found"
                    if operation == "within_radius":
                        context += f" within {radius_km}km of ({latitude}, {longitude})"
                    elif operation == "contains_point":
                        context += f" containing point ({latitude}, {longitude})"
                    context += f". The table has {total:,} features with geometry."
                    parts.append(context)
            except duckdb.Error as exc:
                logger.debug("Could not count features in %s: %s", table, exc)
            return "\n".join(parts)

        return format_records(records, row_count=len(records))

    return await asyncio.to_thread(_run)


@mcp.tool(annotations=READONLY)
async def list_geo_datasets(
    format_filter: str | None = None,
    limit: int = 50,
    portal: str | None = None,
    ctx: Context = None,
) -> str:
    """Find all datasets that contain geospatial resources (SHP, KML, GeoJSON).

    Only CKAN portals (Ontario, Toronto) are searched: the lookup filters on
    resource format, which ArcGIS Hub portals cannot do. The response says
    which portals were searched, and names any CKAN portal that failed.

    Args:
        format_filter: Filter to specific format: "SHP", "KML", "GEOJSON", or None for all
        limit: Max results per portal
        portal: Narrow to one portal. Default: all portals.
    """
    geo_formats = [format_filter.upper()] if format_filter else ["SHP", "KML", "GEOJSON"]
    configs = get_lifespan_state(ctx)["portal_configs"]

    async def _list_geo(portal_key: str) -> list[dict]:
        if is_arcgis_portal(ctx, portal_key):
            # The search is a CKAN res_format filter; ArcGIS Hub would ignore
            # it and return arbitrary datasets.
            raise FiltersNotSupportedError("resource-format filter not supported")
        ckan, _ = get_deps(ctx, portal_key)
        datasets = []
        seen_ids = set()
        for fmt in geo_formats:
            result = await ckan.package_search(filters={"res_format": fmt}, rows=min(limit, 50))
            for ds in result["results"]:
                if ds["id"] not in seen_ids:
                    seen_ids.add(ds["id"])
                    geo_resources = [
                        {"id": r["id"], "name": r.get("name"), "format": r.get("format"), "size": r.get("size")}
                        for r in ds.get("resources", [])
                        if (r.get("format") or "").upper() in ("SHP", "KML", "GEOJSON", "ZIP")
                    ]
                    datasets.append({
                        "id": f"{portal_key}:{ds['id']}",
                        "title": ds.get("title"),
                        "organization": ds.get("organization", {}).get("title"),
                        "geo_resources": geo_resources,
                    })
        return datasets

    raw = await fan_out(ctx, portal, _list_geo)
    all_datasets = []
    searched = []
    not_searched = []
    skipped = []
    for portal_key, result, error in raw:
        if error is None:
            searched.append(portal_key)
            all_datasets.extend(result or [])
        elif is_arcgis_portal(ctx, portal_key):
            not_searched.append(portal_key)
        else:
            # A CKAN portal that failed: say so, or the list looks complete.
            skipped.append({"portal": portal_key, "portal_name": configs[portal_key].name, "reason": error})

    ckan_names = ", ".join(configs[k].name for k in searched) or "none"
    note = f"Searched CKAN portals only ({ckan_names})."
    if not_searched:
        note += (
            f" ArcGIS Hub portals ({', '.join(not_searched)}) cannot be filtered by "
            f"resource format and were not searched; use search_datasets with a "
            f"portal parameter to browse them."
        )

    text = md_response(total=len(all_datasets), searched=note, datasets=all_datasets[:limit])
    return text + ("\n" + format_skipped_portals(skipped) if skipped else "")

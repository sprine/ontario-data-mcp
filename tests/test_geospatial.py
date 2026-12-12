"""Tests for the geospatial tools (offline: no portals, no spatial extension)."""
from __future__ import annotations

import io
import os
import zipfile
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ontario_data.cache import CacheManager
from ontario_data.portals import PORTALS
from ontario_data.tools import geospatial
from ontario_data.utils import DownloadTooLargeError


@pytest.fixture
def cache(tmp_path):
    c = CacheManager(db_path=str(tmp_path / "test.duckdb"))
    c.initialize()
    return c


def make_ctx(cache: CacheManager, client=None):
    ctx = MagicMock()
    ctx.lifespan_context = {
        "cache": cache,
        "http_client": MagicMock(),
        "portal_configs": PORTALS,
        "portal_clients": {"ontario": client or AsyncMock()},
    }
    ctx.report_progress = AsyncMock()
    return ctx


def make_zip(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def ckan_client_for(fmt: str, url: str = "https://example.com/data"):
    client = AsyncMock()
    client.resource_show.return_value = {
        "id": "res-0001", "package_id": "pkg-1", "format": fmt, "url": url,
    }
    client.package_show.return_value = {"id": "pkg-1", "name": "parks"}
    return client


class TestZipExtraction:
    def test_extracts_normal_archive(self, tmp_path):
        content = make_zip({"a.txt": b"hello", "sub/b.txt": b"world"})
        geospatial._extract_zip_safely(content, str(tmp_path))
        assert (tmp_path / "a.txt").read_bytes() == b"hello"
        assert (tmp_path / "sub" / "b.txt").read_bytes() == b"world"

    def test_refuses_archive_that_inflates_past_cap(self, tmp_path):
        # ~1 MB of zeros compresses to about a kilobyte.
        content = make_zip({"bomb.shp": b"\0" * 1_000_000})
        assert len(content) < 5_000
        with pytest.raises(DownloadTooLargeError, match="would extract to"):
            geospatial._extract_zip_safely(content, str(tmp_path), max_bytes=100_000)
        assert os.listdir(tmp_path) == []

    def test_total_is_summed_across_members(self, tmp_path):
        content = make_zip({f"f{i}.bin": b"\0" * 40_000 for i in range(5)})
        with pytest.raises(DownloadTooLargeError):
            geospatial._extract_zip_safely(content, str(tmp_path), max_bytes=100_000)
        assert os.listdir(tmp_path) == []

    def test_refuses_too_many_members(self, tmp_path):
        content = make_zip({f"f{i}": b"" for i in range(11)})
        with pytest.raises(DownloadTooLargeError, match="entries"):
            geospatial._extract_zip_safely(content, str(tmp_path), max_members=10)
        assert os.listdir(tmp_path) == []

    def test_path_traversal_still_refused(self, tmp_path):
        target = tmp_path / "out"
        target.mkdir()
        content = make_zip({"../escaped.txt": b"x"})
        with pytest.raises(ValueError, match="outside target directory"):
            geospatial._extract_zip_safely(content, str(target))
        assert not (tmp_path / "escaped.txt").exists()

    def test_default_cap_is_tied_to_download_cap(self):
        from ontario_data.utils import MAX_DOWNLOAD_BYTES

        assert geospatial.MAX_ZIP_EXTRACTED_BYTES == 4 * MAX_DOWNLOAD_BYTES

    @pytest.mark.asyncio
    async def test_load_geodata_refuses_zip_bomb(self, cache, monkeypatch):
        monkeypatch.setattr(geospatial, "MAX_ZIP_EXTRACTED_BYTES", 100_000)
        content = make_zip({"bomb.shp": b"\0" * 1_000_000})
        ctx = make_ctx(cache, ckan_client_for("ZIP"))
        fetch = patch.object(geospatial, "fetch_bounded", AsyncMock(return_value=content))
        with fetch, pytest.raises(DownloadTooLargeError):
            await geospatial.load_geodata(resource_id="ontario:res-0001", ctx=ctx)
        assert not cache.is_cached("res-0001")


def geojson_bytes(points: dict[str, tuple[float, float]], crs: str | None = None) -> bytes:
    import json

    doc = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {"name": name},
                "geometry": {"type": "Point", "coordinates": list(xy)},
            }
            for name, xy in points.items()
        ],
    }
    if crs:
        doc["crs"] = {"type": "name", "properties": {"name": crs}}
    return json.dumps(doc).encode()


TORONTO = (-79.3832, 43.6532)
OTTAWA = (-75.6972, 45.4215)


class TestLoadGeodata:
    @pytest.mark.asyncio
    async def test_loads_geojson(self, cache):
        content = geojson_bytes({"Toronto": TORONTO, "Ottawa": OTTAWA})
        ctx = make_ctx(cache, ckan_client_for("GeoJSON"))
        with patch.object(geospatial, "fetch_bounded", AsyncMock(return_value=content)):
            result = await geospatial.load_geodata(resource_id="ontario:res-0001", ctx=ctx)

        assert "**status:** loaded" in result
        assert "geo_ontario_parks_res-0001" in result
        rows = cache.query('SELECT name, geometry_wkt, geometry_type FROM "geo_ontario_parks_res-0001" ORDER BY name')
        assert [r["name"] for r in rows] == ["Ottawa", "Toronto"]
        assert rows[1]["geometry_wkt"].startswith("POINT (-79.38")
        assert rows[0]["geometry_type"] == "Point"

    @pytest.mark.asyncio
    async def test_unsupported_format(self, cache):
        ctx = make_ctx(cache, ckan_client_for("PDF"))
        fetch = patch.object(geospatial, "fetch_bounded", AsyncMock(return_value=b"%PDF"))
        with fetch, pytest.raises(ValueError, match="Unsupported geospatial format: PDF"):
            await geospatial.load_geodata(resource_id="ontario:res-0001", ctx=ctx)


class TestRefreshGeoTables:
    """U4: refresh_cache sent geo_ tables through the tabular downloader, which
    cannot read SHP/KML and builds a different schema for GeoJSON."""

    async def _load(self, cache, client, content):
        ctx = make_ctx(cache, client)
        with patch.object(geospatial, "fetch_bounded", AsyncMock(return_value=content)):
            await geospatial.load_geodata(resource_id="ontario:res-0001", ctx=ctx)
        return ctx

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fmt", ["GeoJSON", "KML", "SHP"])
    async def test_refresh_cache_tool_rebuilds_geo_table(self, cache, fmt):
        from ontario_data.tools.retrieval import refresh_cache

        client = ckan_client_for("GeoJSON")
        ctx = await self._load(cache, client, geojson_bytes({"Toronto": TORONTO}))
        table = cache.get_table_name("res-0001")
        columns_before = [c[0] for c in cache.execute_sql(f'DESCRIBE "{table}"')]

        # The portal now serves two features. The bytes stay GeoJSON; for the
        # KML/SHP cases only the parser is stubbed, which is enough to show
        # the geospatial loader (not the tabular one) handles the refresh.
        new_content = geojson_bytes({"Toronto": TORONTO, "Ottawa": OTTAWA})
        client.resource_show.return_value = {**client.resource_show.return_value, "format": fmt}
        real_parse = geospatial._parse_geo_bytes
        parse = patch.object(geospatial, "_parse_geo_bytes", lambda content, _fmt: real_parse(content, "GEOJSON"))
        fetch = patch.object(geospatial, "fetch_bounded", AsyncMock(return_value=new_content))
        with parse, fetch:
            result = await refresh_cache(resource_id="res-0001", ctx=ctx)

        assert "| res-0001 | refreshed | 2 |" in result
        assert [c[0] for c in cache.execute_sql(f'DESCRIBE "{table}"')] == columns_before
        rows = cache.query(f'SELECT name, geometry_type FROM "{table}" ORDER BY name')
        assert rows == [
            {"name": "Ottawa", "geometry_type": "Point"},
            {"name": "Toronto", "geometry_type": "Point"},
        ]

    def test_cli_refresh_rebuilds_geo_table(self, cache, capsys):
        import argparse
        import asyncio

        import httpx
        import respx

        from ontario_data.cli import cmd_refresh

        asyncio.run(self._load(cache, ckan_client_for("GeoJSON"), geojson_bytes({"Toronto": TORONTO})))
        table = cache.get_table_name("res-0001")
        api = "https://data.ontario.ca/api/3/action"
        new_content = geojson_bytes({"Toronto": TORONTO, "Ottawa": OTTAWA})

        with respx.mock, patch("ontario_data.cli._make_cache", return_value=cache):
            respx.get(f"{api}/resource_show").mock(return_value=httpx.Response(200, json={
                "success": True,
                "result": {"id": "res-0001", "package_id": "pkg-1", "format": "GEOJSON",
                           "url": "https://files.example.com/parks.geojson"},
            }))
            respx.get(f"{api}/package_show").mock(return_value=httpx.Response(200, json={
                "success": True, "result": {"id": "pkg-1", "name": "parks", "update_frequency": "yearly"},
            }))
            respx.get("https://files.example.com/parks.geojson").mock(
                return_value=httpx.Response(200, content=new_content)
            )
            cmd_refresh(argparse.Namespace(resource_id="res-0001"))

        assert "Refreshed res-0001: 2 rows" in capsys.readouterr().out
        rows = cache.query(f'SELECT name, geometry_type FROM "{table}" ORDER BY name')
        assert [r["name"] for r in rows] == ["Ottawa", "Toronto"]
        assert rows[0]["geometry_type"] == "Point"

    @pytest.mark.asyncio
    async def test_tabular_tables_still_use_the_tabular_downloader(self, cache):
        from ontario_data.tools import retrieval

        client = AsyncMock()
        tabular = AsyncMock(return_value=("df", {}, {}))
        with patch.object(retrieval, "_download_resource_data", tabular):
            out = await retrieval.download_for_table(client, "r1", "ds_ontario_x_r1", MagicMock(), arcgis=False)
        assert out == ("df", {}, {})
        tabular.assert_awaited_once()


class TestReprojection:
    """U5: spatial_query assumes lon/lat; projected sources must be converted."""

    @staticmethod
    def _utm_frame():
        import geopandas as gpd
        from shapely.geometry import Point

        lonlat = gpd.GeoDataFrame(
            {"name": ["Toronto", "Ottawa"]},
            geometry=[Point(*TORONTO), Point(*OTTAWA)],
            crs="EPSG:4326",
        )
        return lonlat.to_crs(epsg=26917)  # NAD83 / UTM zone 17N, metres

    def test_projected_frame_is_reprojected(self):
        utm = self._utm_frame()
        assert utm.geometry.x.min() > 100_000  # really in metres

        df = geospatial._geo_frame_to_table(utm)
        geo = df.attrs["geo"]

        assert geo["original_crs"] == "EPSG:26917"
        assert geo["crs"] == "EPSG:4326"
        assert geo["warning"] is None
        assert set(df["crs"]) == {"EPSG:4326"}
        assert geo["bounds"]["minx"] == pytest.approx(TORONTO[0], abs=1e-4)
        assert geo["bounds"]["maxy"] == pytest.approx(OTTAWA[1], abs=1e-4)
        from shapely import wkt

        toronto = wkt.loads(df.loc[df["name"] == "Toronto", "geometry_wkt"].iloc[0])
        assert (toronto.x, toronto.y) == pytest.approx(TORONTO, abs=1e-4)

    @pytest.mark.parametrize("crs", ["EPSG:4326", "OGC:CRS84"])
    def test_lon_lat_frame_is_left_alone(self, crs):
        import geopandas as gpd
        from shapely.geometry import Point

        gdf = gpd.GeoDataFrame({"name": ["Toronto"]}, geometry=[Point(*TORONTO)], crs=crs)
        df = geospatial._geo_frame_to_table(gdf)
        assert df["geometry_wkt"].iloc[0] == Point(*TORONTO).wkt
        assert df.attrs["geo"]["original_crs"] == crs
        assert df.attrs["geo"]["crs"] == "EPSG:4326"
        assert df.attrs["geo"]["warning"] is None

    def test_unknown_crs_warns_and_keeps_coordinates(self):
        import geopandas as gpd
        from shapely.geometry import Point

        gdf = gpd.GeoDataFrame({"name": ["Toronto"]}, geometry=[Point(*TORONTO)])
        df = geospatial._geo_frame_to_table(gdf)
        geo = df.attrs["geo"]
        assert df["geometry_wkt"].iloc[0] == Point(*TORONTO).wkt
        assert "crs" not in df.columns
        assert geo["crs"] is None and geo["original_crs"] is None
        assert "no coordinate reference system" in geo["warning"]
        assert "projected" not in geo["warning"]

    def test_unknown_crs_with_projected_looking_values_says_so(self):
        import geopandas as gpd
        from shapely.geometry import Point

        gdf = gpd.GeoDataFrame({"name": ["x"]}, geometry=[Point(630_000, 4_833_000)])
        warning = geospatial._geo_frame_to_table(gdf).attrs["geo"]["warning"]
        assert "almost certainly in a projected CRS" in warning

    @pytest.mark.asyncio
    async def test_load_geodata_reports_original_crs(self, cache):
        utm = self._utm_frame()
        ctx = make_ctx(cache, ckan_client_for("SHP"))
        fetch = patch.object(geospatial, "fetch_bounded", AsyncMock(return_value=b"PK\x03\x04"))
        parse = patch.object(geospatial, "_parse_geo_bytes", lambda content, fmt: utm)
        with fetch, parse:
            result = await geospatial.load_geodata(resource_id="ontario:res-0001", ctx=ctx)

        assert "**crs:** EPSG:4326" in result
        assert "**original_crs:** EPSG:26917" in result
        assert "warning" not in result
        table = cache.get_table_name("res-0001")
        wkts = [r[0] for r in cache.execute_sql(f'SELECT geometry_wkt FROM "{table}" ORDER BY name')]
        assert wkts[1].startswith("POINT (-79.38")

    @pytest.mark.asyncio
    async def test_load_geodata_warns_when_crs_unknown(self, cache):
        import geopandas as gpd
        from shapely.geometry import Point

        gdf = gpd.GeoDataFrame({"name": ["Toronto"]}, geometry=[Point(*TORONTO)])
        ctx = make_ctx(cache, ckan_client_for("SHP"))
        fetch = patch.object(geospatial, "fetch_bounded", AsyncMock(return_value=b"PK\x03\x04"))
        parse = patch.object(geospatial, "_parse_geo_bytes", lambda content, fmt: gdf)
        with fetch, parse:
            result = await geospatial.load_geodata(resource_id="ontario:res-0001", ctx=ctx)
        assert result.splitlines()[0].startswith("- **warning:** **The source has no coordinate reference system")
        assert "**original_crs:** None" in result

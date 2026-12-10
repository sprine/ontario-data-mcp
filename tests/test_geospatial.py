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

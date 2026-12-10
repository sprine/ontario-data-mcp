"""Tests for the download path of the retrieval tools (mocked HTTP)."""
from __future__ import annotations

import base64
import zlib
from unittest.mock import AsyncMock, MagicMock

import httpx
import pandas as pd
import pytest

from ontario_data.cache import CacheManager
from ontario_data.portals import PORTALS
from ontario_data.tools.retrieval import _download_resource_data

# A legacy Excel 97-2003 workbook (one sheet: city/permits, two rows), written
# once with xlwt and stored zlib-compressed. xlwt is not a dependency.
_XLS_FIXTURE = zlib.decompress(base64.b64decode(
    "eNrtWE1oE0EU/maTND+k6aamQiuUULBqzUW8eKmrgvZkrSIoIui2ySG0JmVdkHrQas1REDwpXgq9eKl6qYoe9OZB"
    "iOhBEISkHj0JCh7arG/ezmKqOTRgi8p8y7x5+96bmZedN28y86aars0/6qvjF+xHCA0vjo4mmaASD15MkN7zJBvU"
    "MSqexj+FeIwmsiOCZ52vo3IO5XzXYeBh+CVRYJnKWUxjtFwqZDcRh9gHW0gfhokK3CNJCr3sVTfTCaZbmD5gy+dM"
    "D7DkJtNhsq2JM6hao0P7VBSfNgZYl4Ls9zG3+cCSPejBKxnFV28J3zaCg07Rnvo7Ff3hJBZA8zZSKBUce6qGDE3g"
    "Ar55WeBrsFJfZLV8c+UCJP++Vh5tIb9thIFZeOc5wCtIohqSmjDytmuvIEccgjJRdGdoqqcLzoWie5G4k2WnXHLL"
    "tGKPua59yU7I9MzL2VyznDs5zJNE8+hiPs3BblLCXrn/5e3R8THrHEtmOYX7iX679A0erskW1DjFGnaPbYeY7mZ6"
    "nXvdxnwf0wyFKNWDYz2KOTLHNjdYO0jj7GW8s3Y08TuJr3w+/qS/8snaRfziSP1yZvG9NY8B2njy1F4+c8iJnLh7"
    "R+KpFdRCJYWPTHt/SxAxw1S+e2o368IqEsymmfpv8usIZS9a2Au2lz1eMRLsTxrLwrc3WtgbbB9S9v7XX5IbrNGN"
    "JamkdPUTCWhoaGhoaGhoaGhsIIT6Ox9SB42IOjRE1b3OKpWGvib5b3ECZXpcOpgeRolqBzNtxc9WRETQl1hnm+C+"
    "UOIUje5gEuPsx2Tb8UuHPtH8e9bd0PxzS6jd8Rvt+LnB4/8AlnnJzQ=="
))


@pytest.fixture
def cache(tmp_path):
    c = CacheManager(db_path=str(tmp_path / "test.duckdb"))
    c.initialize()
    return c


def make_ctx(cache: CacheManager, client, http_client=None):
    ctx = MagicMock()
    ctx.lifespan_context = {
        "cache": cache,
        "http_client": http_client or MagicMock(),
        "portal_configs": PORTALS,
        "portal_clients": {"ontario": client},
    }
    ctx.report_progress = AsyncMock()
    return ctx


def file_resource_client(fmt: str, url: str = "https://example.com/file"):
    """A CKAN client mock for a resource that is a plain file (no datastore)."""
    client = AsyncMock()
    client.resource_show.return_value = {
        "id": "res-file-1", "package_id": "pkg-1", "format": fmt, "url": url,
        "datastore_active": False,
    }
    client.package_show.return_value = {"id": "pkg-1", "name": "permits", "update_frequency": "yearly"}
    return client


def http_serving(body: bytes) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, content=body)))


class TestLegacyExcel:
    """B9: .xls is an accepted format, so its reader (xlrd) must be installed."""

    def test_xlrd_is_a_declared_dependency(self):
        from importlib.metadata import requires

        deps = [r.split(";")[0].strip().lower() for r in requires("ontario-data-mcp")]
        assert any(d.startswith("xlrd") for d in deps), deps

    @pytest.mark.asyncio
    async def test_xls_resource_is_parsed(self):
        async with http_serving(_XLS_FIXTURE) as http:
            df, _, _ = await _download_resource_data(
                file_resource_client("XLS"), "res-file-1", http,
            )
        assert list(df.columns) == ["city", "permits"]
        assert df.to_dict("records") == [
            {"city": "Toronto", "permits": 120}, {"city": "Ottawa", "permits": 45},
        ]

    @pytest.mark.asyncio
    async def test_xls_download_end_to_end(self, cache):
        from ontario_data.tools.retrieval import download_resource

        async with http_serving(_XLS_FIXTURE) as http:
            ctx = make_ctx(cache, file_resource_client("xls"), http)
            result = await download_resource(resource_id="ontario:res-file-1", ctx=ctx)
        assert "downloaded" in result
        table = cache.get_table_name("res-file-1")
        assert cache.query(f'SELECT sum(permits) AS n FROM "{table}"') == [{"n": 165}]


class TestCsvDownload:
    @pytest.mark.asyncio
    async def test_latin1_fallback(self):
        body = "ville,n\nMontr\xe9al,1\n".encode("latin-1")
        async with http_serving(body) as http:
            df, _, _ = await _download_resource_data(file_resource_client("CSV"), "res-file-1", http)
        assert df.to_dict("records") == [{"ville": "Montr\xe9al", "n": 1}]
        assert isinstance(df, pd.DataFrame)

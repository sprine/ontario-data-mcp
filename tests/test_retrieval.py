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
from ontario_data.tools.retrieval import _download_arcgis_resource_data, _download_resource_data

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


def _xlsx(sheets: dict[str, pd.DataFrame]) -> bytes:
    import io

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        for name, frame in sheets.items():
            frame.to_excel(writer, sheet_name=name, index=False)
    return buf.getvalue()


class TestMultiSheetExcel:
    """Only the first sheet is loaded; the response must name the others."""

    DATA = pd.DataFrame({"city": ["Toronto", "Ottawa"], "permits": [120, 45]})

    @pytest.mark.asyncio
    async def test_other_sheets_are_named_in_the_response(self, cache):
        from ontario_data.tools.retrieval import download_resource

        body = _xlsx({
            "Data": self.DATA,
            "Notes": pd.DataFrame({"note": ["Source: city records"]}),
            "2019": self.DATA,
        })
        async with http_serving(body) as http:
            ctx = make_ctx(cache, file_resource_client("XLSX"), http)
            result = await download_resource(resource_id="ontario:res-file-1", ctx=ctx)

        assert "excel_sheets" in result
        assert "Notes" in result and "2019" in result
        assert "Only the first sheet" in result
        table = cache.get_table_name("res-file-1")
        assert cache.query(f'SELECT sum(permits) AS n FROM "{table}"') == [{"n": 165}]

    @pytest.mark.asyncio
    async def test_single_sheet_workbook_adds_nothing(self, cache):
        from ontario_data.tools.retrieval import download_resource

        async with http_serving(_xlsx({"Data": self.DATA})) as http:
            ctx = make_ctx(cache, file_resource_client("XLSX"), http)
            result = await download_resource(resource_id="ontario:res-file-1", ctx=ctx)

        assert "downloaded" in result
        assert "excel_sheets" not in result

    @pytest.mark.asyncio
    async def test_first_sheet_is_the_one_loaded(self):
        body = _xlsx({"Notes": pd.DataFrame({"note": ["read me"]}), "Data": self.DATA})
        async with http_serving(body) as http:
            df, _, _ = await _download_resource_data(file_resource_client("XLSX"), "res-file-1", http)
        assert list(df.columns) == ["note"]
        assert df.attrs["excel_sheets"] == {"loaded": "Notes", "skipped": ["Data"]}


class TestCsvDownload:
    @pytest.mark.asyncio
    async def test_latin1_fallback(self):
        body = "ville,n\nMontr\xe9al,1\n".encode("latin-1")
        async with http_serving(body) as http:
            df, _, _ = await _download_resource_data(file_resource_client("CSV"), "res-file-1", http)
        assert df.to_dict("records") == [{"ville": "Montr\xe9al", "n": 1}]
        assert isinstance(df, pd.DataFrame)


def datastore_client(records, *, truncated=False, total=None, resource_id="res-ds-1"):
    client = AsyncMock()
    client.resource_show.return_value = {
        "id": resource_id, "package_id": "pkg-1", "format": "CSV",
        "url": "https://example.com/d.csv", "datastore_active": True,
    }
    client.package_show.return_value = {"id": "pkg-1", "name": "big", "update_frequency": "monthly"}
    client.datastore_search_all.return_value = {
        "records": records, "fields": [],
        "total": len(records) if total is None else total, "truncated": truncated,
    }
    return client


class TestTruncatedDownloads:
    """U3: download_resource / refresh_cache say when the copy is incomplete."""

    RECORDS = tuple({"_id": i, "n": i} for i in range(1, 6))

    @pytest.mark.asyncio
    async def test_download_resource_states_truncation_first(self, cache):
        from ontario_data.tools.retrieval import download_resource

        ctx = make_ctx(cache, datastore_client(list(self.RECORDS), truncated=True, total=1_234_567))
        result = await download_resource(resource_id="ontario:res-ds-1", ctx=ctx)

        first_line = result.splitlines()[0]
        assert "TRUNCATED DOWNLOAD" in first_line
        assert "only 5 of 1,234,567 rows" in first_line
        assert "**status:** downloaded_truncated" in result
        assert cache.is_cached("res-ds-1")

    @pytest.mark.asyncio
    async def test_complete_download_has_no_warning(self, cache):
        from ontario_data.tools.retrieval import download_resource

        ctx = make_ctx(cache, datastore_client(list(self.RECORDS)))
        result = await download_resource(resource_id="ontario:res-ds-1", ctx=ctx)
        assert "TRUNCATED" not in result
        assert "**status:** downloaded\n" in result

    @pytest.mark.asyncio
    async def test_refresh_cache_states_truncation(self, cache):
        from ontario_data.tools.retrieval import download_resource, refresh_cache

        client = datastore_client(list(self.RECORDS))
        ctx = make_ctx(cache, client)
        await download_resource(resource_id="ontario:res-ds-1", ctx=ctx)

        client.datastore_search_all.return_value = {
            "records": list(self.RECORDS[:3]), "fields": [], "total": 9000, "truncated": True,
        }
        result = await refresh_cache(resource_id="res-ds-1", ctx=ctx)
        assert "TRUNCATED DOWNLOAD: only 3 of 9,000 rows" in result.splitlines()[0]
        assert "| res-ds-1 | refreshed_truncated | 3 |" in result

    @pytest.mark.asyncio
    async def test_refresh_cache_reports_errors_after_a_success(self, cache):
        """The error text was dropped from the table when a success row came first."""
        from ontario_data.tools.retrieval import download_resource, refresh_cache

        ok = datastore_client(list(self.RECORDS), resource_id="aaaaaaaa-ok")
        ctx = make_ctx(cache, ok)
        await download_resource(resource_id="ontario:aaaaaaaa-ok", ctx=ctx)
        ok.resource_show.return_value = {**ok.resource_show.return_value, "id": "bbbbbbbb-bad"}
        await download_resource(resource_id="ontario:bbbbbbbb-bad", ctx=ctx)

        async def show(resource_id):
            if resource_id == "bbbbbbbb-bad":
                raise RuntimeError("portal exploded")
            return {"id": resource_id, "package_id": "pkg-1", "format": "CSV",
                    "url": "https://example.com/d.csv", "datastore_active": True}

        ok.resource_show = AsyncMock(side_effect=show)
        result = await refresh_cache(ctx=ctx)
        assert "| aaaaaaaa-ok | refreshed | 5 |" in result
        assert "| bbbbbbbb-bad | error |" in result
        assert "portal exploded" in result

    def test_truncation_warning_helper(self):
        from ontario_data.tools.retrieval import truncation_warning

        df = pd.DataFrame({"n": [1, 2]})
        assert truncation_warning(df) is None
        df.attrs["truncated"] = {"rows": 2, "total": 2}
        assert "only 2 rows were retrieved" in truncation_warning(df)

class TestArcgisDownload:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("portal, resource_id, dataset_id", [
        ("ottawa", "abc123_0", "abc123_0"),
        ("kitchener", "abc123_0", "abc123_0"),
        ("waterloo", "abc123", "abc123_0"),
        ("region-waterloo", "abc123_0", "abc123_2"),
    ])
    async def test_no_csv_links_to_resolved_dataset(self, portal, resource_id, dataset_id):
        client = AsyncMock()
        client.base_url = PORTALS[portal].base_url
        client.package_show.return_value = {"id": dataset_id}
        client.get_download_url.return_value = None
        http = MagicMock()

        with pytest.raises(ValueError, match="No CSV download available") as exc:
            await _download_arcgis_resource_data(client, resource_id, http)

        assert f"{client.base_url}/datasets/{dataset_id}/explore" in str(exc.value)
        client.get_download_url.assert_awaited_once_with(resource_id, fmt="csv")
        assert not http.mock_calls

    @pytest.mark.asyncio
    async def test_csv_download_unchanged(self):
        client = AsyncMock()
        client.base_url = PORTALS["ottawa"].base_url
        dataset = {"id": "abc123_0", "name": "permits"}
        client.package_show.return_value = dataset
        csv_url = "https://example.com/permits.csv"
        client.get_download_url.return_value = csv_url

        async with http_serving(b"city,permits\nOttawa,45\n") as http:
            df, resource, returned_dataset = await _download_arcgis_resource_data(client, "abc123_0", http)

        assert df.to_dict("records") == [{"city": "Ottawa", "permits": 45}]
        assert resource == {
            "id": "abc123_0", "package_id": "abc123_0", "format": "CSV",
            "url": csv_url, "datastore_active": False,
        }
        assert returned_dataset == dataset
        client.get_download_url.assert_awaited_once_with("abc123_0", fmt="csv")

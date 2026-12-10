import pytest
import httpx
import respx
from ontario_data.ckan_client import CKANClient

BASE_URL = "https://data.ontario.ca"


@pytest.fixture
def client():
    return CKANClient(base_url=BASE_URL)


class TestPackageSearch:
    @respx.mock
    @pytest.mark.asyncio
    async def test_basic_search(self, client):
        respx.get(f"{BASE_URL}/api/3/action/package_search").mock(
            return_value=httpx.Response(200, json={
                "success": True,
                "result": {
                    "count": 1,
                    "results": [{"id": "abc", "title": "Test Dataset", "name": "test-dataset"}],
                },
            })
        )
        result = await client.package_search(query="test")
        assert result["count"] == 1
        assert result["results"][0]["title"] == "Test Dataset"

    @respx.mock
    @pytest.mark.asyncio
    async def test_search_with_filters(self, client):
        route = respx.get(f"{BASE_URL}/api/3/action/package_search").mock(
            return_value=httpx.Response(200, json={
                "success": True,
                "result": {"count": 0, "results": []},
            })
        )
        await client.package_search(query="health", filters={"organization": "health"}, rows=5)
        request = route.calls[0].request
        assert "fq=organization%3Ahealth" in str(request.url) or "organization" in str(request.url)


class TestPackageShow:
    @respx.mock
    @pytest.mark.asyncio
    async def test_get_dataset(self, client):
        respx.get(f"{BASE_URL}/api/3/action/package_show").mock(
            return_value=httpx.Response(200, json={
                "success": True,
                "result": {
                    "id": "abc",
                    "title": "Test",
                    "resources": [{"id": "r1", "format": "CSV", "url": "http://example.com/data.csv"}],
                },
            })
        )
        result = await client.package_show("abc")
        assert result["title"] == "Test"
        assert len(result["resources"]) == 1


class TestDatastoreSearch:
    @respx.mock
    @pytest.mark.asyncio
    async def test_basic_datastore_query(self, client):
        respx.get(f"{BASE_URL}/api/3/action/datastore_search").mock(
            return_value=httpx.Response(200, json={
                "success": True,
                "result": {
                    "total": 100,
                    "records": [{"_id": 1, "name": "Alice"}],
                    "fields": [{"id": "_id", "type": "int"}, {"id": "name", "type": "text"}],
                },
            })
        )
        result = await client.datastore_search("r1", limit=1)
        assert result["total"] == 100
        assert result["records"][0]["name"] == "Alice"

    @respx.mock
    @pytest.mark.asyncio
    async def test_datastore_sql(self, client):
        respx.get(f"{BASE_URL}/api/3/action/datastore_search_sql").mock(
            return_value=httpx.Response(200, json={
                "success": True,
                "result": {
                    "records": [{"count": 42}],
                    "fields": [{"id": "count", "type": "int"}],
                },
            })
        )
        result = await client.datastore_sql('SELECT count(*) FROM "r1"')
        assert result["records"][0]["count"] == 42


class TestListEndpoints:
    @respx.mock
    @pytest.mark.asyncio
    async def test_tag_list(self, client):
        respx.get(f"{BASE_URL}/api/3/action/tag_list").mock(
            return_value=httpx.Response(200, json={
                "success": True,
                "result": ["economy", "health", "education"],
            })
        )
        result = await client.tag_list()
        assert "health" in result

    @respx.mock
    @pytest.mark.asyncio
    async def test_organization_list(self, client):
        respx.get(f"{BASE_URL}/api/3/action/organization_list").mock(
            return_value=httpx.Response(200, json={
                "success": True,
                "result": [{"name": "health", "title": "Health", "package_count": 386}],
            })
        )
        result = await client.organization_list(all_fields=True)
        assert result[0]["name"] == "health"


class TestErrorHandling:
    @respx.mock
    @pytest.mark.asyncio
    async def test_api_error_raises(self, client):
        respx.get(f"{BASE_URL}/api/3/action/package_show").mock(
            return_value=httpx.Response(200, json={
                "success": False,
                "error": {"message": "Not found", "__type": "Not Found Error"},
            })
        )
        with pytest.raises(Exception, match="Not found"):
            await client.package_show("nonexistent")

    @respx.mock
    @pytest.mark.asyncio
    async def test_http_error_raises(self, client):
        respx.get(f"{BASE_URL}/api/3/action/package_show").mock(
            return_value=httpx.Response(500)
        )
        with pytest.raises(httpx.HTTPStatusError):
            await client.package_show("anything")




def _datastore_pages(rows: list[dict], *, with_total: bool = True, total: int | None = None):
    """respx side effect serving `rows` through limit/offset like CKAN does."""
    def handler(request: httpx.Request) -> httpx.Response:
        limit = int(request.url.params["limit"])
        offset = int(request.url.params["offset"])
        result = {"fields": [{"id": "n", "type": "int"}], "records": rows[offset:offset + limit]}
        if with_total:
            result["total"] = len(rows) if total is None else total
        return httpx.Response(200, json={"success": True, "result": result})
    return handler


class TestDatastoreSearchAll:
    """U3: a shortened download must be flagged, never silent."""

    ROWS = tuple({"n": i} for i in range(7))
    URL = f"{BASE_URL}/api/3/action/datastore_search"

    @respx.mock
    @pytest.mark.asyncio
    async def test_collects_all_pages(self, client):
        route = respx.get(self.URL).mock(side_effect=_datastore_pages(list(self.ROWS)))
        result = await client.datastore_search_all("r1", page_size=3)
        assert result["records"] == list(self.ROWS)
        assert result["total"] == 7
        assert result["truncated"] is False
        assert route.call_count == 3

    @respx.mock
    @pytest.mark.asyncio
    async def test_missing_total_pages_until_short_page(self, client):
        """Without `total` the old loop stopped after the first page."""
        route = respx.get(self.URL).mock(side_effect=_datastore_pages(list(self.ROWS), with_total=False))
        result = await client.datastore_search_all("r1", page_size=3)
        assert result["records"] == list(self.ROWS)
        assert result["total"] == 7
        assert result["truncated"] is False
        assert route.call_count == 3

    @respx.mock
    @pytest.mark.asyncio
    async def test_missing_total_with_exact_multiple_of_page_size(self, client):
        rows = list(self.ROWS[:6])
        route = respx.get(self.URL).mock(side_effect=_datastore_pages(rows, with_total=False))
        result = await client.datastore_search_all("r1", page_size=3)
        assert result["records"] == rows
        assert result["truncated"] is False
        assert route.call_count == 3  # the third, empty page ends it

    @respx.mock
    @pytest.mark.asyncio
    async def test_row_cap_sets_truncated(self, client, monkeypatch):
        monkeypatch.setattr(CKANClient, "MAX_RECORDS", 4)
        respx.get(self.URL).mock(side_effect=_datastore_pages(list(self.ROWS)))
        result = await client.datastore_search_all("r1", page_size=2)
        assert len(result["records"]) == 4
        assert result["total"] == 7
        assert result["truncated"] is True

    @respx.mock
    @pytest.mark.asyncio
    async def test_row_cap_without_total_sets_truncated(self, client, monkeypatch):
        monkeypatch.setattr(CKANClient, "MAX_RECORDS", 4)
        respx.get(self.URL).mock(side_effect=_datastore_pages(list(self.ROWS), with_total=False))
        result = await client.datastore_search_all("r1", page_size=2)
        assert len(result["records"]) == 4
        assert result["truncated"] is True

    @respx.mock
    @pytest.mark.asyncio
    async def test_total_equal_to_cap_is_not_truncated(self, client, monkeypatch):
        monkeypatch.setattr(CKANClient, "MAX_RECORDS", 4)
        respx.get(self.URL).mock(side_effect=_datastore_pages(list(self.ROWS)[:4]))
        result = await client.datastore_search_all("r1", page_size=2)
        assert len(result["records"]) == 4
        assert result["truncated"] is False

    @respx.mock
    @pytest.mark.asyncio
    async def test_portal_delivering_fewer_rows_than_total_is_truncated(self, client):
        respx.get(self.URL).mock(side_effect=_datastore_pages(list(self.ROWS)[:5], total=100))
        result = await client.datastore_search_all("r1", page_size=3)
        assert len(result["records"]) == 5
        assert result["total"] == 100
        assert result["truncated"] is True

    @respx.mock
    @pytest.mark.asyncio
    async def test_empty_resource(self, client):
        respx.get(self.URL).mock(side_effect=_datastore_pages([]))
        result = await client.datastore_search_all("r1", page_size=3)
        assert result["records"] == []
        assert result["total"] == 0
        assert result["truncated"] is False


class TestFilterQueryQuoting:
    """U7: fq values with spaces or Solr syntax must be sent as one phrase."""

    @pytest.mark.parametrize("value, expected", [
        ("CSV", "CSV"),
        ("health", "health"),
        ("health-care_2.0", "health-care_2.0"),
        ("geo*", "geo*"),
        ("Ministry of Health", '"Ministry of Health"'),
        ("  padded value ", '"padded value"'),
        ("a:b", '"a:b"'),
        ("text/csv", '"text/csv"'),
        ("R&D (pilot)", '"R&D (pilot)"'),
        ("C++", '"C++"'),
        ('say "hi" now', '"say \\"hi\\" now"'),
        ("back\\slash x", '"back\\\\slash x"'),
        ('"already quoted"', '"already quoted"'),
        ("[2020 TO 2024]", "[2020 TO 2024]"),
        ("(CSV OR XLSX)", "(CSV OR XLSX)"),
        (2024, "2024"),
        ("", ""),
    ])
    def test_fq_value(self, value, expected):
        from ontario_data.ckan_client import _fq_value

        assert _fq_value(value) == expected

    @respx.mock
    @pytest.mark.asyncio
    async def test_package_search_sends_quoted_fq(self, client):
        route = respx.get(f"{BASE_URL}/api/3/action/package_search").mock(
            return_value=httpx.Response(200, json={"success": True, "result": {"count": 0, "results": []}})
        )
        await client.package_search(
            query="beds", filters={"organization": "Ministry of Health", "res_format": "CSV"},
        )
        fq = route.calls.last.request.url.params["fq"]
        assert fq == 'organization:"Ministry of Health" res_format:CSV'

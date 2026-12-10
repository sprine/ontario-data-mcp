import httpx
import pytest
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


class TestHttpErrorBodies:
    """U8: CKAN explains 4xx errors in a JSON body; that text must reach the user."""

    URL = f"{BASE_URL}/api/3/action"

    @respx.mock
    @pytest.mark.asyncio
    async def test_404_with_ckan_body(self, client):
        from ontario_data.ckan_client import CKANError

        route = respx.get(f"{self.URL}/package_show").mock(return_value=httpx.Response(404, json={
            "success": False, "error": {"message": "Not found", "__type": "Not Found Error"},
        }))
        with pytest.raises(CKANError) as excinfo:
            await client.package_show("nope")
        assert str(excinfo.value) == "package_show failed (HTTP 404): Not found"
        assert excinfo.value.status_code == 404
        assert route.call_count == 1  # not retried

    @respx.mock
    @pytest.mark.asyncio
    async def test_409_validation_error_lists_fields(self, client):
        from ontario_data.ckan_client import CKANError

        respx.get(f"{self.URL}/datastore_search").mock(return_value=httpx.Response(409, json={
            "success": False,
            "error": {"__type": "Validation Error", "fields": ["Unknown field: yeer"], "limit": "Invalid integer"},
        }))
        with pytest.raises(CKANError) as excinfo:
            await client.datastore_search("r1")
        text = str(excinfo.value)
        assert "HTTP 409" in text
        assert "Validation Error" in text
        assert "fields: Unknown field: yeer" in text
        assert "limit: Invalid integer" in text

    @respx.mock
    @pytest.mark.asyncio
    async def test_400_sql_error_message(self, client):
        from ontario_data.ckan_client import CKANError

        respx.get(f"{self.URL}/datastore_search_sql").mock(return_value=httpx.Response(400, json={
            "success": False,
            "error": {"__type": "Validation Error", "query": ['column "yeer" does not exist']},
        }))
        with pytest.raises(CKANError, match=r'HTTP 400.*column "yeer" does not exist'):
            await client.datastore_sql('SELECT yeer FROM "r1"')

    @respx.mock
    @pytest.mark.asyncio
    @pytest.mark.parametrize("response", [
        httpx.Response(404),
        httpx.Response(404, text="<html>Not Found</html>"),
        httpx.Response(403, json={"detail": "forbidden by proxy"}),
        httpx.Response(404, json=["not", "a", "dict"]),
    ])
    async def test_4xx_without_ckan_body_is_still_an_http_error(self, client, response):
        respx.get(f"{self.URL}/package_show").mock(return_value=response)
        with pytest.raises(httpx.HTTPStatusError):
            await client.package_show("nope")

    @respx.mock
    @pytest.mark.asyncio
    async def test_error_is_classified_as_not_transient(self, client):
        from ontario_data.ckan_client import CKANError
        from ontario_data.utils import is_transient_error

        respx.get(f"{self.URL}/package_show").mock(return_value=httpx.Response(404, json={
            "success": False, "error": {"message": "Not found", "__type": "Not Found Error"},
        }))
        with pytest.raises(CKANError) as excinfo:
            await client.package_show("nope")
        assert is_transient_error(excinfo.value) is False

    def test_plain_ckan_error_has_no_status(self):
        from ontario_data.ckan_client import CKANError

        assert CKANError("boom").status_code is None

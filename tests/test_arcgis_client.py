"""Tests for ArcGISHubClient — mocked HTTP responses."""
from __future__ import annotations

from unittest.mock import AsyncMock

import httpx
import pytest

from ontario_data.arcgis_client import ArcGISHubClient

_FAKE_REQUEST = httpx.Request("GET", "https://open.ottawa.ca/api/test")


def make_ogc_search_response(features: list[dict], total: int = 1) -> dict:
    """Build a minimal OGC Records API response."""
    return {
        "type": "FeatureCollection",
        "features": features,
        "numberMatched": total,
        "numberReturned": len(features),
    }


def make_ogc_feature(
    item_id: str = "abc123",
    title: str = "Test Dataset",
    description: str = "A test",
    tags: list[str] | None = None,
    modified: str = "2025-06-01T00:00:00Z",
    item_type: str = "Feature Service",
) -> dict:
    """Build a mock OGC search feature.

    The real OGC API returns bare item IDs (no layer suffix).
    The client appends ``_0`` for layered types (Feature Service, etc.).
    """
    return {
        "id": item_id,
        "type": "Feature",
        "properties": {
            "id": item_id,
            "title": title,
            "description": description,
            "tags": tags or ["transit"],
            "owner": "CityofOttawa_GISsupport",
            "modified": modified,
            "type": item_type,
            "url": f"https://services.arcgis.com/G6F8XLCl5KtAlZ2G/arcgis/rest/services/{title}/FeatureServer/0",
        },
    }


def make_hub_v3_dataset(
    ds_id: str = "abc123_0",
    title: str = "Park Parking Lots",
    description: str = "City parks",
    tags: list[str] | None = None,
    modified: str = "2025-06-01T00:00:00Z",
    url: str = "https://services.arcgis.com/.../FeatureServer/0",
) -> dict:
    """Build a minimal Hub v3 dataset response."""
    return {
        "data": {
            "id": ds_id,
            "type": "dataset",
            "attributes": {
                "id": ds_id,
                "name": title.lower().replace(" ", "-"),
                "title": title,
                "description": description,
                "tags": tags or ["parks"],
                "url": url,
                "modified": modified,
                "created": "2020-01-01T00:00:00Z",
                "license": "Open Government Licence",
                "owner": "CityofOttawa_GISsupport",
                "orgName": "City of Ottawa",
                "layers": [
                    {"id": 0, "name": title, "geometryType": "esriGeometryPoint"}
                ],
            },
        }
    }


def make_downloads_api_response(csv_url: str = "https://open.ottawa.ca/datasets/abc123_0.csv") -> dict:
    return {
        "data": [
            {
                "id": "abc123_0_csv",
                "type": "download",
                "attributes": {
                    "format": "csv",
                    "url": csv_url,
                    "status": "ready",
                }
            }
        ]
    }


class TestPackageSearch:
    @pytest.mark.asyncio
    async def test_basic_search(self):
        mock_response = httpx.Response(
            200,
            request=_FAKE_REQUEST,
            json=make_ogc_search_response(
                [make_ogc_feature(title="Ottawa Cycling")], total=1
            ),
        )
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = mock_response

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        result = await client.package_search(query="cycling", rows=5)

        assert result["count"] == 1
        assert len(result["results"]) == 1
        ds = result["results"][0]
        assert ds["title"] == "Ottawa Cycling"
        assert ds["id"] == "abc123_0"
        assert ds["organization"]["title"] == "City of Ottawa"

    @pytest.mark.asyncio
    async def test_pagination_params(self):
        mock_response = httpx.Response(
            200,
            request=_FAKE_REQUEST,
            json=make_ogc_search_response([], total=0),
        )
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = mock_response

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        await client.package_search(query="test", rows=10, start=20)

        call_args = mock_client.get.call_args
        params = call_args.kwargs.get("params") or call_args[1].get("params", {})
        assert params["limit"] == 10
        # start is a 0-based offset; OGC Records startindex is 1-based.
        # (This assertion used to expect 20, i.e. the off-by-one itself.)
        assert params["startindex"] == 21

    @pytest.mark.asyncio
    @pytest.mark.parametrize("start, expected", [(0, None), (1, 2), (10, 11)])
    async def test_startindex_is_one_based(self, start, expected):
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = httpx.Response(
            200, request=_FAKE_REQUEST, json=make_ogc_search_response([], total=0),
        )
        client = ArcGISHubClient(base_url="https://open.ottawa.ca", http_client=mock_client)
        await client.package_search(query="test", rows=10, start=start)

        params = mock_client.get.call_args.kwargs["params"]
        assert params.get("startindex") == expected

    @pytest.mark.asyncio
    async def test_empty_results(self):
        mock_response = httpx.Response(
            200,
            request=_FAKE_REQUEST,
            json=make_ogc_search_response([], total=0),
        )
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = mock_response

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        result = await client.package_search(query="nonexistent")
        assert result["count"] == 0
        assert result["results"] == []


class TestPackageShow:
    @pytest.mark.asyncio
    async def test_returns_ckan_shape(self):
        mock_response = httpx.Response(200, request=_FAKE_REQUEST, json=make_hub_v3_dataset())
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = mock_response

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        ds = await client.package_show("abc123_0")

        assert ds["id"] == "abc123_0"
        assert ds["title"] == "Park Parking Lots"
        assert ds["notes"] == "City parks"
        assert ds["organization"]["title"] == "City of Ottawa"
        assert isinstance(ds["tags"], list)
        assert ds["tags"][0]["name"] == "parks"
        assert isinstance(ds["resources"], list)
        assert len(ds["resources"]) >= 1

    @pytest.mark.asyncio
    async def test_404_raises(self):
        mock_response = httpx.Response(404, request=_FAKE_REQUEST, json={"error": "not found"})
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = mock_response

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        with pytest.raises(httpx.HTTPStatusError):
            await client.package_show("nonexistent_0")


class TestResourceShow:
    @pytest.mark.asyncio
    async def test_returns_resource_dict(self):
        """resource_show calls package_show and extracts the matching resource."""
        mock_response = httpx.Response(200, request=_FAKE_REQUEST, json=make_hub_v3_dataset(ds_id="abc123_0"))
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = mock_response

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        resource = await client.resource_show("abc123_0")
        assert resource["id"] == "abc123_0"
        assert resource["package_id"] == "abc123_0"
        assert "url" in resource
        assert resource["datastore_active"] is False


class TestCompatMethods:
    @pytest.mark.asyncio
    async def test_organization_list_returns_single_org_with_count(self):
        mock_response = httpx.Response(
            200,
            request=_FAKE_REQUEST,
            json=make_ogc_search_response([], total=665),
        )
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = mock_response

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca",
            http_client=mock_client,
            org_name="ottawa",
            org_title="City of Ottawa",
        )
        orgs = await client.organization_list()
        assert len(orgs) == 1
        assert orgs[0]["title"] == "City of Ottawa"
        assert orgs[0]["package_count"] == 665

    @pytest.mark.asyncio
    async def test_organization_list_without_counts(self):
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca",
            http_client=mock_client,
            org_name="ottawa",
            org_title="City of Ottawa",
        )
        orgs = await client.organization_list(include_dataset_count=False)
        assert len(orgs) == 1
        assert orgs[0]["package_count"] == 0
        mock_client.get.assert_not_called()

    @pytest.mark.asyncio
    async def test_tag_list_returns_empty(self):
        client = ArcGISHubClient(base_url="https://open.ottawa.ca", http_client=AsyncMock())
        tags = await client.tag_list()
        assert tags == []


class TestDownloadMethods:
    @pytest.mark.asyncio
    async def test_get_download_url_csv(self):
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = httpx.Response(
            200, request=_FAKE_REQUEST, json=make_downloads_api_response("https://example.com/data.csv")
        )

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        url = await client.get_download_url("abc123_0", fmt="csv")
        assert url == "https://example.com/data.csv"

    @pytest.mark.asyncio
    async def test_get_download_url_not_found(self):
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = httpx.Response(404, request=_FAKE_REQUEST)

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        url = await client.get_download_url("abc123_0", fmt="csv")
        assert url is None

    @pytest.mark.asyncio
    async def test_get_download_url_retries_on_429_then_succeeds(self):
        """A 429 is retried; the eventual 200 returns the URL."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.side_effect = [
            httpx.Response(429, request=_FAKE_REQUEST),
            httpx.Response(
                200, request=_FAKE_REQUEST,
                json=make_downloads_api_response("https://example.com/data.csv"),
            ),
        ]

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        url = await client.get_download_url("abc123_0", fmt="csv")
        assert url == "https://example.com/data.csv"
        assert mock_client.get.call_count == 2

    @pytest.mark.asyncio
    async def test_get_download_url_retries_on_500_then_succeeds(self):
        """A 500 is retried; the eventual 200 returns the URL."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.side_effect = [
            httpx.Response(500, request=_FAKE_REQUEST),
            httpx.Response(
                200, request=_FAKE_REQUEST,
                json=make_downloads_api_response("https://example.com/data.csv"),
            ),
        ]

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        url = await client.get_download_url("abc123_0", fmt="csv")
        assert url == "https://example.com/data.csv"

    @pytest.mark.asyncio
    async def test_get_download_url_returns_none_after_exhausted_retries(self):
        """Persistent 429s exhaust retries and return None rather than raising."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = httpx.Response(429, request=_FAKE_REQUEST)

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        url = await client.get_download_url("abc123_0", fmt="csv")
        assert url is None
        # Should have tried max_retries + 1 = 4 times
        assert mock_client.get.call_count == 4

    @pytest.mark.asyncio
    async def test_get_download_url_returns_none_on_connect_error(self):
        """Network errors exhaust retries gracefully and return None."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.side_effect = httpx.ConnectError("connection refused")

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        url = await client.get_download_url("abc123_0", fmt="csv")
        assert url is None


class TestLayerIndexFallback:
    @pytest.mark.asyncio
    async def test_package_show_falls_back_to_alternative_layer(self):
        """When _0 returns 404, package_show tries _1, _2, … and succeeds."""
        layer1_data = make_hub_v3_dataset(ds_id="abc123_1", title="Bus Stops")
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.side_effect = [
            httpx.Response(404, request=_FAKE_REQUEST),   # abc123_0 → 404
            httpx.Response(200, request=_FAKE_REQUEST, json=layer1_data),  # abc123_1 → 200
        ]

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        ds = await client.package_show("abc123_0")
        assert ds["id"] == "abc123_1"
        assert ds["title"] == "Bus Stops"

    @pytest.mark.asyncio
    async def test_package_show_raises_when_no_layer_found(self):
        """All layer indices returning 404 causes the final raise_for_status to raise."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.return_value = httpx.Response(404, request=_FAKE_REQUEST)

        client = ArcGISHubClient(
            base_url="https://open.ottawa.ca", http_client=mock_client
        )
        with pytest.raises(httpx.HTTPStatusError):
            await client.package_show("abc123_0")


def _v3_dataset(item_id: str = "abc123_0") -> dict:
    return {"data": {"id": item_id, "attributes": {"title": "Parks", "description": "d", "tags": []}}}


class TestRetryPolicy:
    """I5: search and show retry like the Downloads call, and honour the timeout setting."""

    def _client(self, responses, **kwargs):
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.get.side_effect = responses
        return ArcGISHubClient(base_url="https://open.ottawa.ca", http_client=mock_client, **kwargs), mock_client

    @pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
    async def test_package_search_retries_transient_status(self, status):
        client, http = self._client([
            httpx.Response(status, request=_FAKE_REQUEST),
            httpx.Response(200, request=_FAKE_REQUEST, json=make_ogc_search_response([make_ogc_feature()])),
        ])
        result = await client.package_search(query="parks")
        assert result["count"] == 1
        assert http.get.call_count == 2

    async def test_package_show_retries_transient_status(self):
        client, http = self._client([
            httpx.Response(503, request=_FAKE_REQUEST),
            httpx.Response(200, request=_FAKE_REQUEST, json=_v3_dataset()),
        ])
        result = await client.package_show("abc123_0")
        assert result["title"] == "Parks"
        assert http.get.call_count == 2

    async def test_network_errors_are_retried(self):
        client, http = self._client([
            httpx.ConnectError("boom"),
            httpx.ReadTimeout("slow"),
            httpx.Response(200, request=_FAKE_REQUEST, json=_v3_dataset()),
        ])
        assert (await client.package_show("abc123_0"))["title"] == "Parks"
        assert http.get.call_count == 3

    async def test_gives_up_after_max_retries_with_the_http_error(self):
        client, http = self._client([httpx.Response(503, request=_FAKE_REQUEST)] * 10)
        with pytest.raises(httpx.HTTPStatusError) as exc_info:
            await client.package_search(query="parks")
        assert exc_info.value.response.status_code == 503
        assert http.get.call_count == 4  # first attempt + 3 retries, as for downloads

    async def test_gives_up_after_max_retries_with_the_network_error(self):
        client, http = self._client([httpx.ConnectError("boom")] * 10, max_retries=2)
        with pytest.raises(httpx.ConnectError):
            await client.package_show("abc123_0")
        assert http.get.call_count == 3

    async def test_client_errors_are_not_retried(self):
        client, http = self._client([httpx.Response(400, request=_FAKE_REQUEST)] * 3)
        with pytest.raises(httpx.HTTPStatusError):
            await client.package_search(query="parks")
        assert http.get.call_count == 1

    async def test_backoff_is_exponential(self, monkeypatch):
        delays = []

        async def record(delay, result=None):
            delays.append(delay)

        monkeypatch.setattr("asyncio.sleep", record)
        client, _ = self._client([httpx.ConnectError("boom")] * 10, base_delay=1.0)
        with pytest.raises(httpx.ConnectError):
            await client.package_search(query="parks")
        assert delays == [1.0, 2.0, 4.0]

    async def test_timeout_env_is_honoured(self, monkeypatch):
        monkeypatch.setenv("ONTARIO_DATA_TIMEOUT", "7.5")
        client, http = self._client([
            httpx.Response(200, request=_FAKE_REQUEST, json=make_ogc_search_response([])),
        ])
        assert client.timeout == 7.5
        await client.package_search(query="parks")
        assert http.get.call_args.kwargs["timeout"] == 7.5

        own = ArcGISHubClient(base_url="https://open.ottawa.ca")
        try:
            assert (await own._get_client()).timeout == httpx.Timeout(7.5)
        finally:
            await own.close()

    async def test_explicit_timeout_wins(self, monkeypatch):
        monkeypatch.setenv("ONTARIO_DATA_TIMEOUT", "7.5")
        assert ArcGISHubClient(timeout=3).timeout == 3

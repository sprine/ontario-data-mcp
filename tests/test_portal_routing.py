"""Tests for multi-portal routing: parse_portal_id, fan_out, search fan-out, get_deps."""
from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from ontario_data.portals import PORTALS, PortalType


class TestPortalRegistry:
    def test_has_six_portals(self):
        assert set(PORTALS.keys()) == {"ontario", "toronto", "ottawa", "waterloo", "kitchener", "region-waterloo"}

    def test_ontario_is_ckan(self):
        assert PORTALS["ontario"].portal_type == PortalType.CKAN

    def test_toronto_is_ckan(self):
        assert PORTALS["toronto"].portal_type == PortalType.CKAN

    def test_ottawa_is_arcgis(self):
        assert PORTALS["ottawa"].portal_type == PortalType.ARCGIS_HUB

    def test_portal_config_is_frozen(self):
        with pytest.raises(AttributeError):
            PORTALS["ontario"].name = "changed"

    def test_all_have_base_url(self):
        for key, config in PORTALS.items():
            assert config.base_url.startswith("https://"), f"{key} missing https URL"


class TestGetDeps:
    def test_explicit_portal(self, make_portal_context):
        from ontario_data.utils import get_deps

        toronto_ckan = AsyncMock()
        ctx = make_portal_context(
            portal_clients={"toronto": toronto_ckan},
        )
        client, _cache = get_deps(ctx, portal="toronto")
        assert client is toronto_ckan

    def test_unknown_portal_raises(self, make_portal_context):
        from ontario_data.utils import get_deps

        ctx = make_portal_context()
        with pytest.raises(ValueError, match="Unknown portal 'nonexistent'"):
            get_deps(ctx, portal="nonexistent")

    def test_lazy_client_creation(self, make_portal_context):
        from ontario_data.utils import get_deps

        ctx = make_portal_context(portal_clients={})
        _client, _cache = get_deps(ctx, portal="ontario")
        state = ctx.lifespan_context
        assert "ontario" in state["portal_clients"]

    def test_arcgis_portal_creates_client(self, make_portal_context):
        from ontario_data.arcgis_client import ArcGISHubClient
        from ontario_data.utils import get_deps

        ctx = make_portal_context(portal_clients={})
        client, _cache = get_deps(ctx, portal="ottawa")
        assert isinstance(client, ArcGISHubClient)


class TestParsePortalId:
    def test_prefixed_id(self):
        from ontario_data.utils import parse_portal_id

        portal, bare = parse_portal_id("toronto:abc123", {"ontario", "toronto", "ottawa"})
        assert portal == "toronto"
        assert bare == "abc123"

    def test_bare_id(self):
        from ontario_data.utils import parse_portal_id

        portal, bare = parse_portal_id("abc123", {"ontario", "toronto", "ottawa"})
        assert portal is None
        assert bare == "abc123"

    def test_urn_not_treated_as_portal(self):
        from ontario_data.utils import parse_portal_id

        portal, bare = parse_portal_id("urn:uuid:abc", {"ontario", "toronto", "ottawa"})
        assert portal is None
        assert bare == "urn:uuid:abc"

    def test_unknown_prefix_is_bare(self):
        from ontario_data.utils import parse_portal_id

        portal, bare = parse_portal_id("bogus:abc", {"ontario", "toronto"})
        assert portal is None
        assert bare == "bogus:abc"


class TestFanOut:
    @pytest.mark.asyncio
    async def test_first_match_stops_early(self, make_portal_context):
        from ontario_data.utils import fan_out

        ontario_ckan = AsyncMock()
        ctx = make_portal_context(portal_clients={"ontario": ontario_ckan})

        call_log = []

        async def _fn(pk: str):
            call_log.append(pk)
            if pk == "ontario":
                return "found"
            raise ValueError("not found")

        results = await fan_out(ctx, None, _fn, first_match=True)
        assert len(results) == 1
        assert results[0] == ("ontario", "found", None)
        # Should stop after ontario succeeds — toronto never called
        assert call_log == ["ontario"]

    @pytest.mark.asyncio
    async def test_first_match_all_fail_returns_errors(self, make_portal_context):
        from ontario_data.utils import fan_out

        ctx = make_portal_context(portal_clients={})

        async def _fn(pk: str):
            raise ValueError(f"not found on {pk}")

        results = await fan_out(ctx, None, _fn, first_match=True)
        # Should have errors for all portals
        assert len(results) == len(PORTALS)
        portals = [r[0] for r in results]
        assert "ontario" in portals
        assert "toronto" in portals
        assert "ottawa" in portals
        assert all(r[2] is not None for r in results)

    @pytest.mark.asyncio
    async def test_parallel_fan_out_collects_all(self, make_portal_context):
        from ontario_data.utils import fan_out

        ctx = make_portal_context(portal_clients={})

        async def _fn(pk: str):
            return f"result_{pk}"

        results = await fan_out(ctx, None, _fn)
        # All portals
        assert len(results) == len(PORTALS)
        portals = {r[0] for r in results}
        assert {"ontario", "toronto", "ottawa"}.issubset(portals)
        assert all(r[2] is None for r in results)

    @pytest.mark.asyncio
    async def test_portal_param_narrows_to_one(self, make_portal_context):
        from ontario_data.utils import fan_out

        ctx = make_portal_context(portal_clients={})

        async def _fn(pk: str):
            return f"result_{pk}"

        results = await fan_out(ctx, "toronto", _fn)
        assert len(results) == 1
        assert results[0][0] == "toronto"


class TestSearchDatasetsFanOut:
    @pytest.mark.asyncio
    async def test_fans_out_to_all_portals(self, make_portal_context):
        from ontario_data.tools.discovery import search_datasets

        ontario_ckan = AsyncMock()
        ontario_ckan.package_search.return_value = {
            "count": 1,
            "results": [
                {
                    "id": "ds1", "title": "Ontario Transit", "resources": [],
                    "organization": {"title": "MTO"}, "tags": [],
                },
            ],
        }
        toronto_ckan = AsyncMock()
        toronto_ckan.package_search.return_value = {
            "count": 2,
            "results": [
                {"id": "ds2", "title": "TTC Routes", "resources": [], "organization": {"title": "TTC"}, "tags": []},
            ],
        }
        ottawa_arcgis = AsyncMock()
        ottawa_arcgis.package_search.return_value = {
            "count": 1,
            "results": [
                {
                    "id": "ds3_0", "title": "OC Transpo", "resources": [],
                    "organization": {"title": "City of Ottawa"}, "tags": [],
                },
            ],
        }

        ctx = make_portal_context(
            portal_clients={"ontario": ontario_ckan, "toronto": toronto_ckan, "ottawa": ottawa_arcgis},
        )
        result = await search_datasets(query="transit", ctx=ctx)
        assert "3 portals" in result
        assert "Ontario Transit" in result
        assert "TTC Routes" in result
        assert "OC Transpo" in result

    @pytest.mark.asyncio
    async def test_portal_param_narrows(self, make_portal_context):
        from ontario_data.tools.discovery import search_datasets

        toronto_ckan = AsyncMock()
        toronto_ckan.package_search.return_value = {
            "count": 1,
            "results": [
                {"id": "ds2", "title": "TTC Routes", "resources": [], "organization": {"title": "TTC"}, "tags": []},
            ],
        }

        ctx = make_portal_context(portal_clients={"toronto": toronto_ckan})
        result = await search_datasets(query="transit", portal="toronto", ctx=ctx)
        assert "1 portal" in result
        assert "TTC Routes" in result

    @pytest.mark.asyncio
    async def test_error_graceful(self, make_portal_context):
        from ontario_data.tools.discovery import search_datasets

        ontario_ckan = AsyncMock()
        ontario_ckan.package_search.return_value = {"count": 0, "results": []}
        toronto_ckan = AsyncMock()
        toronto_ckan.package_search.side_effect = Exception("Connection timeout")

        ctx = make_portal_context(
            portal_clients={"ontario": ontario_ckan, "toronto": toronto_ckan},
        )
        result = await search_datasets(query="transit", ctx=ctx)
        # Ontario had 0 results but no error, so it counts as searched
        assert "1 portal" in result
        # Toronto should be in skipped with error
        assert "Connection timeout" in result

    @pytest.mark.asyncio
    async def test_prefixed_ids(self, make_portal_context):
        from ontario_data.tools.discovery import search_datasets

        ontario_ckan = AsyncMock()
        ontario_ckan.package_search.return_value = {
            "count": 1,
            "results": [{"id": "ds1", "title": "Test", "resources": [], "organization": {"title": "Org"}, "tags": []}],
        }

        ctx = make_portal_context(portal_clients={"ontario": ontario_ckan})
        result = await search_datasets(query="test", portal="ontario", ctx=ctx)
        assert "ontario:ds1" in result

    @pytest.mark.asyncio
    @pytest.mark.parametrize("filter_kwargs", [
        {"organization": "health"},
        {"resource_format": "CSV"},
        {"update_frequency": "monthly"},
    ])
    async def test_filters_skip_arcgis_portals(self, make_portal_context, filter_kwargs):
        """U1: ArcGIS ignores CKAN filters, so its unfiltered hits must not be
        mixed in with filtered CKAN results."""
        from ontario_data.tools.discovery import search_datasets

        def client(ds_id, title):
            c = AsyncMock()
            c.package_search.return_value = {
                "count": 1,
                "results": [
                    {"id": ds_id, "title": title, "resources": [], "organization": {"title": "Org"}, "tags": []},
                ],
            }
            return c

        clients = {
            "ontario": client("ds1", "Ontario Filtered"),
            "toronto": client("ds2", "Toronto Filtered"),
            "ottawa": client("ds3_0", "Ottawa Unfiltered"),
            "waterloo": client("ds4_0", "Waterloo Unfiltered"),
            "kitchener": client("ds5_0", "Kitchener Unfiltered"),
            "region-waterloo": client("ds6_0", "Region Unfiltered"),
        }
        ctx = make_portal_context(portal_clients=clients)
        result = await search_datasets(query="transit", ctx=ctx, **filter_kwargs)

        assert "Ontario Filtered" in result and "Toronto Filtered" in result
        assert "Unfiltered" not in result
        assert "2 portals" in result
        for name in ("Ottawa Open Data", "City of Waterloo Open Data",
                     "City of Kitchener Open Data", "Region of Waterloo Open Data"):
            assert f"*Skipped {name}:* filters not supported" in result
        for key in ("ottawa", "waterloo", "kitchener", "region-waterloo"):
            clients[key].package_search.assert_not_called()
        assert clients["ontario"].package_search.call_args.kwargs["filters"]

    @pytest.mark.asyncio
    async def test_no_filters_still_searches_arcgis(self, make_portal_context):
        from ontario_data.tools.discovery import search_datasets

        ottawa = AsyncMock()
        ottawa.package_search.return_value = {
            "count": 1,
            "results": [
                {
                    "id": "ds3_0", "title": "OC Transpo", "resources": [],
                    "organization": {"title": "Ottawa"}, "tags": [],
                },
            ],
        }
        ctx = make_portal_context(portal_clients={"ottawa": ottawa})
        result = await search_datasets(query="transit", portal="ottawa", ctx=ctx)
        assert "OC Transpo" in result
        assert "filters not supported" not in result

    @pytest.mark.asyncio
    async def test_filter_with_arcgis_portal_param_explains(self, make_portal_context):
        from ontario_data.tools.discovery import search_datasets

        ottawa = AsyncMock()
        ctx = make_portal_context(portal_clients={"ottawa": ottawa})
        result = await search_datasets(query="transit", portal="ottawa", resource_format="CSV", ctx=ctx)
        assert "*Skipped Ottawa Open Data:* filters not supported" in result
        ottawa.package_search.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kwargs", [{}, {"query": ""}, {"query": "   "}, {"q": " "}, {"organization": "health"}])
    async def test_empty_query_returns_friendly_message(self, make_portal_context, kwargs):
        """B2: this used to raise TypeError (positional arg to md_response)."""
        from ontario_data.tools.discovery import search_datasets

        ontario_ckan = AsyncMock()
        ctx = make_portal_context(portal_clients={"ontario": ontario_ckan})
        result = await search_datasets(ctx=ctx, **kwargs)
        assert isinstance(result, str)
        assert "provide a search query" in result
        ontario_ckan.package_search.assert_not_called()

    @pytest.mark.asyncio
    async def test_q_alias_still_searches(self, make_portal_context):
        from ontario_data.tools.discovery import search_datasets

        ontario_ckan = AsyncMock()
        ontario_ckan.package_search.return_value = {"count": 0, "results": []}
        ctx = make_portal_context(portal_clients={"ontario": ontario_ckan})
        await search_datasets(q="transit", portal="ontario", ctx=ctx)
        assert ontario_ckan.package_search.call_args.kwargs["query"] == "transit"


class TestListPortals:
    @pytest.mark.asyncio
    async def test_lists_all_portals(self, make_portal_context):
        from ontario_data.tools.discovery import list_portals

        ctx = make_portal_context()
        result = await list_portals(ctx=ctx)
        assert "ontario" in result
        assert "toronto" in result
        assert "ottawa" in result

    @pytest.mark.asyncio
    async def test_no_active_marker(self, make_portal_context):
        from ontario_data.tools.discovery import list_portals

        ctx = make_portal_context()
        result = await list_portals(ctx=ctx)
        assert "active_portal" not in result


class TestMakeTableNamePortalPrefix:
    def test_default_portal_is_ontario(self):
        from ontario_data.utils import make_table_name

        result = make_table_name("covid cases", "abcd1234")
        assert result.startswith("ds_ontario_")

    def test_toronto_prefix(self):
        from ontario_data.utils import make_table_name

        result = make_table_name("ttc routes", "abcd1234", portal="toronto")
        assert result.startswith("ds_toronto_")

    def test_different_portals_produce_different_names(self):
        from ontario_data.utils import make_table_name

        ont = make_table_name("transit", "abcd1234", portal="ontario")
        tor = make_table_name("transit", "abcd1234", portal="toronto")
        assert ont != tor


class TestListGeoDatasetsPortals:
    """U1: list_geo_datasets is a CKAN res_format search."""

    def _ckan(self, ds_id):
        c = AsyncMock()
        c.package_search.return_value = {
            "count": 1,
            "results": [{
                "id": ds_id, "title": f"Geo {ds_id}", "organization": {"title": "Org"},
                "resources": [{"id": "r1", "name": "shape", "format": "SHP", "size": 1}],
            }],
        }
        return c

    @pytest.mark.asyncio
    async def test_only_ckan_portals_are_queried(self, make_portal_context):
        from ontario_data.tools.geospatial import list_geo_datasets

        arcgis = {k: AsyncMock() for k in ("ottawa", "waterloo", "kitchener", "region-waterloo")}
        clients = {"ontario": self._ckan("a"), "toronto": self._ckan("b"), **arcgis}
        ctx = make_portal_context(portal_clients=clients)
        result = await list_geo_datasets(format_filter="SHP", ctx=ctx)

        assert "ontario:a" in result and "toronto:b" in result
        assert "**total:** 2" in result
        assert "Searched CKAN portals only (Ontario Open Data, Toronto Open Data)" in result
        assert "ottawa, waterloo, kitchener, region-waterloo" in result
        for client in arcgis.values():
            client.package_search.assert_not_called()

    @pytest.mark.asyncio
    async def test_arcgis_portal_param(self, make_portal_context):
        from ontario_data.tools.geospatial import list_geo_datasets

        ottawa = AsyncMock()
        ctx = make_portal_context(portal_clients={"ottawa": ottawa})
        result = await list_geo_datasets(portal="ottawa", ctx=ctx)
        assert "**total:** 0" in result
        assert "ArcGIS Hub portals (ottawa) cannot be filtered" in result
        ottawa.package_search.assert_not_called()


class TestSkippedPortalsAreReported:
    """I7: a portal that fails must be named, not silently left out."""

    def _all_clients(self):
        import httpx

        def ok_ckan(tag):
            c = AsyncMock()
            c.organization_list.return_value = [{"name": f"org-{tag}", "title": f"Org {tag}", "package_count": 3}]
            c.tag_list.return_value = [{"name": f"tag-{tag}", "count": 2}]
            c.package_search.return_value = {
                "count": 1,
                "results": [{
                    "id": f"geo-{tag}", "title": "Geo", "organization": {"title": "Org"},
                    "resources": [{"id": "r1", "name": "s", "format": "SHP", "size": 1}],
                }],
            }
            return c

        broken = AsyncMock()
        error = httpx.ConnectError("connection refused")
        broken.organization_list.side_effect = error
        broken.tag_list.side_effect = error
        broken.package_search.side_effect = error

        arcgis = {}
        for key in ("ottawa", "waterloo", "kitchener", "region-waterloo"):
            c = AsyncMock()
            c.organization_list.return_value = [{"name": key, "title": key, "package_count": 1}]
            c.tag_list.return_value = []
            arcgis[key] = c
        return {"ontario": ok_ckan("on"), "toronto": broken, **arcgis}

    async def test_list_organizations(self, make_portal_context):
        from ontario_data.tools.discovery import list_organizations

        result = await list_organizations(ctx=make_portal_context(portal_clients=self._all_clients()))

        assert "org-on" in result
        assert "*Skipped Toronto Open Data:*" in result
        assert "connection refused" in result
        assert result.count("*Skipped") == 1

    async def test_list_topics(self, make_portal_context):
        from ontario_data.tools.discovery import list_topics

        result = await list_topics(ctx=make_portal_context(portal_clients=self._all_clients()))

        assert "tag-on" in result
        assert "*Skipped Toronto Open Data:*" in result
        assert result.count("*Skipped") == 1

    async def test_list_geo_datasets(self, make_portal_context):
        from ontario_data.tools.geospatial import list_geo_datasets

        result = await list_geo_datasets(ctx=make_portal_context(portal_clients=self._all_clients()))

        assert "ontario:geo-on" in result
        assert "Searched CKAN portals only (Ontario Open Data)." in result
        assert "*Skipped Toronto Open Data:*" in result
        # ArcGIS portals are explained in the note, not listed as failures.
        assert result.count("*Skipped") == 1

    async def test_single_failing_portal(self, make_portal_context):
        from ontario_data.tools.discovery import list_organizations

        clients = {"toronto": self._all_clients()["toronto"]}
        result = await list_organizations(portal="toronto", ctx=make_portal_context(portal_clients=clients))

        assert "*Skipped Toronto Open Data:*" in result

    async def test_nothing_skipped_adds_nothing(self, make_portal_context):
        from ontario_data.tools.discovery import list_organizations, list_topics

        clients = self._all_clients()
        clients["toronto"] = clients["ontario"]
        ctx = make_portal_context(portal_clients=clients)

        assert "Skipped" not in await list_organizations(ctx=ctx)
        assert "Skipped" not in await list_topics(ctx=ctx)


class TestFailuresWithoutAMessage:
    """Timeouts often stringify to "": such a failure used to count as a success."""

    def _clients(self, exc):
        ok = AsyncMock()
        ok.organization_list.return_value = [{"name": "org-on", "title": "Org", "package_count": 3}]
        ok.tag_list.return_value = [{"name": "tag-on", "count": 2}]
        ok.package_search.return_value = {
            "count": 1,
            "results": [{
                "id": "ds-on", "title": "Parks", "organization": {"title": "Org"}, "tags": [],
                "resources": [{"id": "r1", "name": "s", "format": "SHP", "size": 1}],
            }],
        }
        silent = AsyncMock()
        for method in (silent.organization_list, silent.tag_list, silent.package_search, silent.package_show):
            method.side_effect = exc
        return {"ontario": ok, "toronto": silent}

    @pytest.fixture(params=["read_timeout", "connect_timeout", "asyncio_timeout", "bare_exception"])
    def ctx(self, request, make_portal_context):
        import asyncio

        import httpx

        exc = {
            "read_timeout": httpx.ReadTimeout(""),
            "connect_timeout": httpx.ConnectTimeout(""),
            "asyncio_timeout": asyncio.TimeoutError(),
            "bare_exception": RuntimeError(),
        }[request.param]
        assert str(exc) == ""
        configs_subset = self._clients(exc)
        context = make_portal_context(portal_clients=configs_subset)
        context.lifespan_context["portal_configs"] = {
            k: v for k, v in context.lifespan_context["portal_configs"].items() if k in configs_subset
        }
        context.expected_reason = "RuntimeError" if request.param == "bare_exception" else "request timed out"
        return context

    def _assert_skipped(self, text, ctx):
        assert "*Skipped Toronto Open Data:*" in text
        assert ctx.expected_reason in text

    async def test_search_datasets(self, ctx):
        from ontario_data.tools.discovery import search_datasets

        result = await search_datasets(query="x", ctx=ctx)  # used to raise AttributeError
        assert "ontario:ds-on" in result
        self._assert_skipped(result, ctx)

    async def test_list_organizations(self, ctx):
        from ontario_data.tools.discovery import list_organizations

        result = await list_organizations(ctx=ctx)
        assert "org-on" in result
        self._assert_skipped(result, ctx)

    async def test_list_topics(self, ctx):
        from ontario_data.tools.discovery import list_topics

        result = await list_topics(ctx=ctx)
        assert "tag-on" in result
        self._assert_skipped(result, ctx)

    async def test_list_geo_datasets(self, ctx):
        from ontario_data.tools.geospatial import list_geo_datasets

        result = await list_geo_datasets(ctx=ctx)
        assert "ontario:ds-on" in result
        assert "Searched CKAN portals only (Ontario Open Data)." in result
        self._assert_skipped(result, ctx)

    async def test_lookup_by_bare_id_reports_the_timeout(self, ctx):
        from ontario_data.utils import resolve_dataset

        ctx.lifespan_context["portal_clients"]["ontario"].package_show.side_effect = ValueError("Not found")
        with pytest.raises(ValueError, match=r"toronto: (request timed out|RuntimeError)"):
            await resolve_dataset(ctx, "some-dataset")


class TestPortalErrorReason:
    def test_reason_is_never_empty(self):
        import asyncio

        import httpx

        from ontario_data.utils import PortalError

        for exc in (httpx.ReadTimeout(""), asyncio.TimeoutError(), RuntimeError(), KeyError()):
            error = PortalError.from_exception(exc)
            assert error and error.strip()
        assert PortalError.from_exception(httpx.ReadTimeout("")) == "request timed out (ReadTimeout)"
        assert PortalError.from_exception(httpx.ReadTimeout("")).transient is True
        assert PortalError.from_exception(httpx.ReadTimeout("slow host")) == "request timed out (slow host)"
        assert PortalError.from_exception(ValueError("Not found")) == "Not found"
        assert PortalError.from_exception(RuntimeError()) == "RuntimeError"

    async def test_empty_success_is_not_a_failure(self, make_portal_context):
        """`error is None` with an empty result is a success with nothing in it."""
        from ontario_data.tools.discovery import list_organizations

        empty = AsyncMock()
        empty.organization_list.return_value = []
        ctx = make_portal_context(portal_clients={"ontario": empty})
        assert "Skipped" not in await list_organizations(portal="ontario", ctx=ctx)

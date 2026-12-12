from __future__ import annotations

import asyncio
import ipaddress
import os
import re
import socket
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, TypeVar
from urllib.parse import urljoin, urlsplit

import httpx

from ontario_data.cache import CacheManager, InvalidQueryError  # noqa: F401
from ontario_data.portals import PORTALS, PortalType
from ontario_data.protocols import PortalClient

if TYPE_CHECKING:
    from fastmcp import Context

# Re-export for consumers
__all__ = [
    "BlockedHostError",
    "DatastoreNotAvailableError",
    "DownloadTooLargeError",
    "FiltersNotSupportedError",
    "PortalError",
    "ResourceNotCachedError",
    "SpatialExtensionError",
    "arcgis_guard",
    "check_download_url",
    "fan_out",
    "fetch_bounded",
    "get_cache",
    "get_deps",
    "get_lifespan_state",
    "infer_portal_from_table",
    "is_arcgis_portal",
    "is_transient_error",
    "make_geo_table_name",
    "make_table_name",
    "parse_portal_id",
    "require_cached",
    "resolve_dataset",
    "resolve_resource_portal",
    "strip_internal_fields",
    "unwrap_first_match",
]

T = TypeVar("T")


class ResourceNotCachedError(Exception):
    """Raised when a tool requires cached data that doesn't exist."""


class DatastoreNotAvailableError(Exception):
    """Raised when a resource has no datastore."""


class SpatialExtensionError(Exception):
    """Raised when DuckDB spatial extension is not available."""


class FiltersNotSupportedError(Exception):
    """Raised for a portal that cannot apply the filters a tool was given.

    Raised inside a fan_out callback so the portal is reported as skipped
    (with this message as the reason) instead of contributing unfiltered
    results.
    """


def get_lifespan_state(ctx: Context) -> dict:
    return ctx.lifespan_context


def get_deps(ctx: Context, portal: str) -> tuple[PortalClient, CacheManager]:
    """Extract portal client and cache manager from MCP context.

    Lazily creates the client for the requested portal on first use.
    portal is required — there is no default.
    """
    state = get_lifespan_state(ctx)
    configs = state["portal_configs"]

    if portal not in configs:
        available = list(configs.keys())
        raise ValueError(f"Unknown portal '{portal}'. Available: {available}")

    clients = state["portal_clients"]
    if portal not in clients:
        config = configs[portal]
        if config.portal_type == PortalType.CKAN:
            from ontario_data.ckan_client import CKANClient
            clients[portal] = CKANClient(
                base_url=config.base_url,
                http_client=state["http_client"],
            )
        elif config.portal_type == PortalType.ARCGIS_HUB:
            from ontario_data.arcgis_client import ArcGISHubClient
            clients[portal] = ArcGISHubClient(
                base_url=config.base_url,
                http_client=state["http_client"],
                org_name=portal,
                org_title=config.name.replace(" Open Data", ""),
                owner_filter=config.owner_filter,
            )
        else:
            raise ValueError(f"Portal '{portal}' uses unknown type {config.portal_type}.")

    return clients[portal], state["cache"]


def parse_portal_id(id_str: str, known_portals: set[str]) -> tuple[str | None, str]:
    """Split 'portal:bare_id'. Returns (None, id_str) if no valid prefix."""
    if ":" in id_str:
        prefix, rest = id_str.split(":", 1)
        if prefix in known_portals:
            return prefix, rest
    return None, id_str


# HTTP statuses that mean "try again later" rather than "this does not exist".
TRANSIENT_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def is_transient_error(exc: BaseException) -> bool:
    """True if *exc* is a rate limit, server error, timeout or connection
    failure — something a retry may fix — judged from the exception's type
    and HTTP status, never from its text.
    """
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in TRANSIENT_STATUS_CODES
    if isinstance(exc, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)):
        return True
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, ConnectionError)):
        return True
    # Portal client errors that carry the HTTP status (e.g. CKANError).
    return getattr(exc, "status_code", None) in TRANSIENT_STATUS_CODES


class PortalError(str):
    """A portal's error message from fan_out, plus whether it was transient.

    It is a str so the ``(portal, result, error)`` tuples keep their shape
    and existing callers can go on formatting the error. The ``transient``
    flag is set from the exception itself (see is_transient_error); the
    message is free text that includes URLs and IDs — a resource ID such as
    "5003e..." or a host with "connect" in it used to be mistaken for an
    HTTP 500 or a connection failure when the text was searched.
    """

    transient: bool

    def __new__(cls, message: str, transient: bool = False):
        obj = super().__new__(cls, message)
        obj.transient = transient
        return obj

    @classmethod
    def from_exception(cls, exc: BaseException) -> PortalError:
        return cls(_describe_exception(exc), transient=is_transient_error(exc))


def _describe_exception(exc: BaseException) -> str:
    """A reason that is never empty.

    Timeouts in particular often have no message at all (httpx.ReadTimeout(""),
    asyncio.TimeoutError()); an empty reason made the failure look like a
    success to anything that tested the error for truthiness.
    """
    text = str(exc).strip()
    if isinstance(exc, (httpx.TimeoutException, TimeoutError, asyncio.TimeoutError)):
        return f"request timed out ({text})" if text else f"request timed out ({type(exc).__name__})"
    return text or type(exc).__name__


async def fan_out(
    ctx: Context,
    portal: str | None,
    fn: Callable[[str], Awaitable[T]],
    *,
    first_match: bool = False,
) -> list[tuple[str, T | None, str | None]]:
    """Run fn(portal_key) across portals.

    first_match=False (default): asyncio.gather all portals, collect all results.
      Returns [(portal_key, result_or_None, error_or_None), ...]. An error is
      a PortalError: the message as a str (never empty), with a ``transient``
      flag. Test it with ``error is not None``, not truthiness.
    first_match=True: try portals sequentially in PORTALS dict order.
      Return on first success. Swallow errors and continue.
      On all-fail, return all errors so caller can build a diagnostic message.

    If portal is specified, only run against that one portal.
    No timeout — relies on each client's own 30s timeout + retry.
    """
    configs = get_lifespan_state(ctx)["portal_configs"]

    keys = [portal] if portal else list(configs.keys())

    if first_match:
        errors: list[tuple[str, None, str]] = []
        for key in keys:
            try:
                result = await fn(key)
                return [(key, result, None)]
            except Exception as exc:  # noqa: BLE001 - any portal failure becomes an error entry
                errors.append((key, None, PortalError.from_exception(exc)))
        return errors

    # Parallel fan-out
    async def _safe(key: str) -> tuple[str, T | None, str | None]:
        try:
            result = await fn(key)
            return (key, result, None)
        except Exception as exc:  # noqa: BLE001 - any portal failure becomes an error entry
            return (key, None, PortalError.from_exception(exc))

    return list(await asyncio.gather(*[_safe(k) for k in keys]))


def unwrap_first_match(
    results: list[tuple[str, T | None, str | None]],
    bare_id: str,
    entity_type: str = "Dataset",
) -> tuple[str, T]:
    """Extract the first success from ``fan_out(first_match=True)`` results.

    Returns ``(portal, result)``.  Raises :class:`ValueError` with a
    consistent, user-friendly message when every portal failed.

    Distinguishes transient errors (rate limits, 5xx, timeouts) from genuine
    not-found responses so callers know whether to retry vs. search again.
    """
    if results and results[0][2] is None:
        return results[0][0], results[0][1]
    errors = (
        "; ".join(f"{pk}: {err}" for pk, _, err in results)
        if results
        else "no portals available"
    )
    has_transient = any(getattr(err, "transient", False) for _, _, err in (results or []))
    if has_transient:
        raise ValueError(
            f"{entity_type} '{bare_id}': one or more portals returned a transient error "
            f"(rate limit or server error) — retry, or use a prefixed ID "
            f"(e.g. 'ontario:{bare_id}') to target one portal. Details: {errors}"
        )
    raise ValueError(
        f"{entity_type} '{bare_id}' not found. Tried: {errors}. "
        f"Use search_datasets to find the correct prefixed ID."
    )


async def resolve_dataset(
    ctx: Context, dataset_id: str
) -> tuple[str, str, dict]:
    """Resolve a (possibly bare) dataset ID to ``(portal, bare_id, ds_dict)``.

    If *dataset_id* carries a portal prefix the call goes directly to that
    portal; otherwise every configured portal is tried sequentially via
    :func:`fan_out`.
    """
    configs = get_lifespan_state(ctx)["portal_configs"]
    portal, bare_id = parse_portal_id(dataset_id, set(configs.keys()))

    async def _show(pk: str):
        client, _ = get_deps(ctx, pk)
        return await client.package_show(bare_id)

    if portal:
        client, _ = get_deps(ctx, portal)
        ds = await client.package_show(bare_id)
    else:
        results = await fan_out(ctx, None, _show, first_match=True)
        portal, ds = unwrap_first_match(results, bare_id, "Dataset")

    return portal, bare_id, ds


async def resolve_resource_portal(
    ctx: Context, resource_id: str
) -> tuple[str, str]:
    """Resolve a (possibly bare) resource ID to ``(portal, bare_id)``.

    Unlike :func:`resolve_dataset` this does **not** return the resource
    dict — callers typically need to make their own follow-up API call
    (e.g. ``resource_show`` or ``datastore_search``) after knowing the portal.
    """
    configs = get_lifespan_state(ctx)["portal_configs"]
    portal, bare_id = parse_portal_id(resource_id, set(configs.keys()))

    if portal:
        return portal, bare_id

    async def _try(pk: str):
        client, _ = get_deps(ctx, pk)
        await client.resource_show(bare_id)
        return pk

    results = await fan_out(ctx, None, _try, first_match=True)
    portal, _ = unwrap_first_match(results, bare_id, "Resource")
    return portal, bare_id


def get_cache(ctx: Context) -> CacheManager:
    return get_lifespan_state(ctx)["cache"]


def strip_internal_fields(records: list[dict]) -> list[dict]:
    """Strip CKAN bookkeeping columns (_id, _full_text, etc.) that clutter
    results returned to the LLM."""
    return [{k: v for k, v in r.items() if not k.startswith("_")} for r in records]


def _slugify_table(name: str, fallback: str = "unknown", max_len: int = 40) -> str:
    """Lowercase, collapse non-alphanumerics to underscores, truncate.
    e.g. 'Ontario COVID-19 Cases' → 'ontario_covid_19_cases'."""
    slug = re.sub(r"[^a-z0-9]", "_", (name or fallback).lower())
    return re.sub(r"_+", "_", slug).strip("_")[:max_len]


def infer_portal_from_table(table_name: str) -> str:
    """Extract portal key from a table name like 'ds_toronto_...' or 'geo_ottawa_...'.

    Inverse of make_table_name / make_geo_table_name. Falls back to 'ontario'
    for legacy names or unexpected formats.
    """
    parts = table_name.split("_", 2)
    if len(parts) >= 3 and parts[0] in ("ds", "geo") and parts[1] in PORTALS:
        return parts[1]
    return "ontario"


def make_table_name(dataset_name: str, resource_id: str, portal: str = "ontario") -> str:
    """Build a deterministic table name like 'ds_ontario_covid_cases_a1b2c3d4'
    so the same resource always lands in the same table."""
    slug = _slugify_table(dataset_name)
    return f"ds_{portal}_{slug}_{resource_id[:8]}"


def make_geo_table_name(dataset_name: str, resource_id: str, portal: str = "ontario") -> str:
    """Like make_table_name but prefixed 'geo_' so spatial tables are
    distinguishable in cache listings."""
    slug = _slugify_table(dataset_name, fallback="geo")
    return f"geo_{portal}_{slug}_{resource_id[:8]}"


def arcgis_guard(resource_id: str, alternative: str = "download_resource + query_cached") -> str:
    """Return a user-friendly 'not available' message for ArcGIS Hub resources.

    Use in tools that rely on CKAN datastore APIs (query_resource, sql_query,
    preview_data, get_resource_schema).
    """
    return (
        "**Not available:** ArcGIS Hub has no remote datastore API.\n\n"
        f"Use {alternative} instead."
    )


def is_arcgis_portal(ctx: Context, portal: str) -> bool:
    """Check if a portal is an ArcGIS Hub portal."""
    configs = get_lifespan_state(ctx)["portal_configs"]
    return portal in configs and configs[portal].portal_type == PortalType.ARCGIS_HUB


def require_cached(cache: CacheManager, resource_id: str) -> str:
    """Return table name, or raise with a user-friendly message that includes
    the download_resource command to run.

    Strips any portal prefix (e.g. 'toronto:abc123' -> 'abc123') before
    cache lookup, since the cache stores bare IDs only.
    """
    _, bare_id = parse_portal_id(resource_id, set(PORTALS.keys()))
    table_name = cache.get_table_name(bare_id)
    if not table_name:
        raise ResourceNotCachedError(
            f"Resource {resource_id} is not cached. "
            f"Use download_resource(resource_id='{resource_id}') first."
        )
    return table_name




class DownloadTooLargeError(Exception):
    """Raised when a remote file exceeds the configured download cap."""


MAX_DOWNLOAD_BYTES = int(float(os.environ.get("ONTARIO_DATA_MAX_DOWNLOAD_MB", "500")) * 1024 * 1024)


class BlockedHostError(ValueError):
    """Raised when a download URL points at a local or private-network address."""


# Downloads may follow at most this many redirects (httpx's own default is 20).
MAX_DOWNLOAD_REDIRECTS = 10

# Lookups slower than this are left to the HTTP client, which fails on its own
# if the name really cannot be resolved.
_RESOLVE_TIMEOUT_S = 5.0


def _private_hosts_allowed() -> bool:
    """ONTARIO_DATA_ALLOW_PRIVATE_HOSTS=1 lifts the block, e.g. for a portal
    mirror on the local network. Read on every call so tests can toggle it."""
    return os.environ.get("ONTARIO_DATA_ALLOW_PRIVATE_HOSTS", "").strip().lower() in ("1", "true", "yes")


def _is_public_ip(address: str) -> bool:
    ip = ipaddress.ip_address(address.split("%", 1)[0])  # drop an IPv6 zone id
    if ip.version == 6 and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_global and not ip.is_multicast


async def _resolve_host(host: str, port: int) -> list[str]:
    """Addresses a host name resolves to, or [] when the lookup fails.

    Tests replace this (see conftest.py) so the suite never touches DNS.
    """
    loop = asyncio.get_running_loop()
    try:
        infos = await asyncio.wait_for(
            loop.getaddrinfo(host, port, type=socket.SOCK_STREAM), _RESOLVE_TIMEOUT_S,
        )
    except (OSError, asyncio.TimeoutError):
        return []
    return [info[4][0] for info in infos]


async def check_download_url(url: str) -> None:
    """Refuse a download URL that is not http(s) or points at a local or
    private-network address.

    Portal metadata controls these URLs. Public hosts are all allowed, since
    portals legitimately link to third-party sites, but a resource URL (or a
    redirect) aimed at localhost, the private ranges, link-local addresses
    such as the cloud metadata service, or any other non-public address is
    refused. Host names are resolved first; when a lookup fails the request
    is left to the HTTP client. This narrows the risk rather than closing it
    completely: a name that resolves differently at connect time (DNS
    rebinding) is not caught.
    """
    parts = urlsplit(str(url))
    scheme = parts.scheme.lower()
    if scheme not in ("http", "https"):
        raise ValueError(
            f"Refusing to download {url!r}: only http and https URLs are supported"
            + (f" (got '{scheme}')." if scheme else " (no URL scheme).")
        )
    if _private_hosts_allowed():
        return
    host = (parts.hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError(f"Refusing to download {url!r}: the URL has no host.")
    refusal = (
        f"Refusing to download {url!r}: {host} is a local or private-network address. "
        "Set ONTARIO_DATA_ALLOW_PRIVATE_HOSTS=1 to allow it."
    )
    if host == "localhost" or host.endswith(".localhost"):
        raise BlockedHostError(refusal)
    try:
        addresses = [str(ipaddress.ip_address(host))]
    except ValueError:
        port = parts.port or (443 if scheme == "https" else 80)
        addresses = await _resolve_host(host, port)
    for address in addresses:
        try:
            public = _is_public_ip(address)
        except ValueError:
            continue
        if not public:
            raise BlockedHostError(refusal)


async def fetch_bounded(
    http_client, url: str, *, timeout: float = 120.0, max_bytes: int = MAX_DOWNLOAD_BYTES
) -> bytes:
    """GET a URL, streaming the body and aborting once it exceeds max_bytes.

    Portal metadata controls these URLs, so a huge or malicious file must not
    be able to exhaust process memory. Every URL, including each redirect
    target, goes through check_download_url first: only http(s) to public
    addresses is fetched, and anything else is refused with a ValueError
    before a request is made.
    """
    current = str(url)
    for _ in range(MAX_DOWNLOAD_REDIRECTS + 1):
        await check_download_url(current)
        async with http_client.stream("GET", current, timeout=timeout, follow_redirects=False) as resp:
            if resp.is_redirect:
                location = resp.headers.get("location")
                if not location:
                    raise ValueError(f"{current} redirected without a Location header.")
                current = urljoin(str(resp.url), location)
                continue
            resp.raise_for_status()
            declared = resp.headers.get("content-length")
            if declared and declared.isdigit() and int(declared) > max_bytes:
                raise DownloadTooLargeError(
                    f"{url} is {int(declared) / 1e6:.0f} MB, over the {max_bytes / 1e6:.0f} MB cap "
                    f"(set ONTARIO_DATA_MAX_DOWNLOAD_MB to raise it)."
                )
            chunks: list[bytes] = []
            received = 0
            async for chunk in resp.aiter_bytes():
                received += len(chunk)
                if received > max_bytes:
                    raise DownloadTooLargeError(
                        f"{url} exceeded the {max_bytes / 1e6:.0f} MB cap "
                        f"(set ONTARIO_DATA_MAX_DOWNLOAD_MB to raise it)."
                    )
                chunks.append(chunk)
            return b"".join(chunks)
    raise ValueError(f"{url} redirected more than {MAX_DOWNLOAD_REDIRECTS} times.")

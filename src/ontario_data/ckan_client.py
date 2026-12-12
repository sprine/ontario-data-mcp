from __future__ import annotations

import asyncio
import logging
import os
import random
import re
import time
from typing import Any

import httpx

logger = logging.getLogger("ontario_data.ckan")

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


# A Solr term that needs no quoting: letters, digits, _ . - and the * ? wildcards.
_FQ_SIMPLE_TOKEN = re.compile(r"[\w.\-*?]+")
_FQ_GROUPS = {"[": "]", "{": "}", "(": ")"}


def _fq_value(value: Any) -> str:
    """Render one filter value for CKAN's Solr ``fq`` parameter.

    ``fq=organization:Ministry of Health`` is parsed by Solr as
    ``organization:Ministry`` plus two free-text terms, and characters such as
    ``:`` or ``/`` are query syntax. Values containing whitespace or Solr
    special characters are therefore sent as a quoted phrase (with ``\\`` and
    ``"`` escaped). Left exactly as given: simple tokens (``CSV``,
    ``health-care``, ``geo*``), values the caller already quoted, and explicit
    Solr range or group syntax (``[2020 TO 2024]``, ``(CSV OR XLSX)``).
    """
    text = str(value).strip()
    if not text or _FQ_SIMPLE_TOKEN.fullmatch(text):
        return text
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        return text
    if len(text) >= 2 and _FQ_GROUPS.get(text[0]) == text[-1]:
        return text
    escaped = text.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


class CKANError(Exception):
    """Error returned by the CKAN API.

    ``status_code`` is the HTTP status when the error came with one (CKAN
    answers 4xx with a JSON error body), else None.
    """

    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


def _ckan_error_message(response: httpx.Response) -> str | None:
    """Extract the message from a CKAN JSON error body, or None if the
    response is not one (HTML error page, empty body, proxy error...).

    CKAN reports errors as ``{"success": false, "error": {...}}``. The error
    object has a ``message`` for most errors; validation errors instead list
    the offending fields, e.g. ``{"__type": "Validation Error",
    "resource_id": ["Not found: Resource"]}``.
    """
    try:
        data = response.json()
    except ValueError:
        return None
    if not isinstance(data, dict) or data.get("success") is not False:
        return None
    error = data.get("error")
    if isinstance(error, str):
        return error or None
    if not isinstance(error, dict):
        return None
    kind = error.get("__type")
    message = error.get("message")
    if not message:
        details = {k: v for k, v in error.items() if k != "__type"}
        message = "; ".join(
            f"{k}: {', '.join(map(str, v)) if isinstance(v, list) else v}"
            for k, v in details.items()
        )
    if not message:
        return kind
    message = str(message)
    # Prefix the error type unless it would only repeat the message
    # ("Not Found Error" / "Not found").
    if kind and kind.lower() not in message.lower() and message.lower() not in kind.lower():
        return f"{kind}: {message}"
    return message


class CKANClient:
    """Async client for the CKAN 2.8 Action API with retry and rate limiting."""

    def __init__(
        self,
        base_url: str = "https://data.ontario.ca",
        timeout: float | None = None,
        http_client: httpx.AsyncClient | None = None,
        max_retries: int = 3,
        base_delay: float = 1.0,
        rate_limit: float | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.api_url = f"{self.base_url}/api/3/action"
        if timeout is None:
            timeout = float(os.environ.get("ONTARIO_DATA_TIMEOUT", "30"))
        self.timeout = timeout
        self._http_client = http_client
        self._owns_client = http_client is None
        self.max_retries = max_retries
        self.base_delay = base_delay
        if rate_limit is None:
            rate_limit = float(os.environ.get("ONTARIO_DATA_RATE_LIMIT", "10"))
        self._min_interval = 1.0 / rate_limit if rate_limit > 0 else 0
        self._last_request_time: float = 0
        # Serializes the check-wait-stamp sequence below. Without it, calls
        # issued together (fan-out, gather) all read the same timestamp, all
        # wait the same remaining time and then hit the portal at once.
        self._rate_lock = asyncio.Lock()

    async def _get_client(self) -> httpx.AsyncClient:
        if self._http_client is None:
            self._http_client = httpx.AsyncClient(timeout=self.timeout)
            self._owns_client = True
        return self._http_client

    async def _rate_limit(self):
        if self._min_interval <= 0:
            return
        async with self._rate_lock:
            elapsed = time.monotonic() - self._last_request_time
            if elapsed < self._min_interval:
                await asyncio.sleep(self._min_interval - elapsed)
            self._last_request_time = time.monotonic()

    async def _request(self, action: str, params: dict[str, Any] | None = None) -> Any:
        """Call a CKAN action API endpoint. Retries with exponential backoff
        + jitter on 429/5xx and connection errors."""
        client = await self._get_client()
        url = f"{self.api_url}/{action}"

        for attempt in range(self.max_retries + 1):
            await self._rate_limit()
            try:
                response = await client.get(url, params=params)

                if response.status_code in RETRYABLE_STATUS_CODES and attempt < self.max_retries:
                    delay = self.base_delay * (2 ** attempt) + random.uniform(0, 0.5)
                    logger.warning(
                        "Retryable HTTP %d from %s (attempt %d/%d), waiting %.1fs",
                        response.status_code, action, attempt + 1, self.max_retries, delay,
                    )
                    await asyncio.sleep(delay)
                    continue

                if 400 <= response.status_code < 500:
                    # Not retryable. CKAN explains 4xx responses in a JSON
                    # body ("Not found", which field failed validation, a SQL
                    # error...); raise_for_status() would discard it and
                    # leave only "Client error '409 Conflict' for url ...".
                    message = _ckan_error_message(response)
                    if message is not None:
                        raise CKANError(
                            f"{action} failed (HTTP {response.status_code}): {message}",
                            status_code=response.status_code,
                        )

                response.raise_for_status()
                try:
                    data = response.json()
                except ValueError as exc:
                    raise CKANError(
                        f"{action} returned non-JSON response "
                        f"(HTTP {response.status_code}, "
                        f"content-type: {response.headers.get('content-type', 'unknown')})"
                    ) from exc
                if not data.get("success"):
                    error = data.get("error", {})
                    msg = error.get("message", str(error))
                    raise CKANError(msg)
                return data["result"]

            except (httpx.ConnectError, httpx.TimeoutException) as e:
                if attempt < self.max_retries:
                    delay = self.base_delay * (2 ** attempt) + random.uniform(0, 0.5)
                    logger.warning(
                        "Connection error for %s (attempt %d/%d): %s, waiting %.1fs",
                        action, attempt + 1, self.max_retries, e, delay,
                    )
                    await asyncio.sleep(delay)
                    continue
                raise

    async def close(self):
        """Only closes the httpx client if we created it (not shared)."""
        if self._owns_client and self._http_client is not None:
            await self._http_client.aclose()
            self._http_client = None

    async def package_search(
        self,
        query: str = "*:*",
        filters: dict[str, str] | None = None,
        sort: str | None = None,
        rows: int = 10,
        start: int = 0,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"q": query, "rows": rows, "start": start}
        if filters:
            fq_parts = [f"{k}:{_fq_value(v)}" for k, v in filters.items()]
            params["fq"] = " ".join(fq_parts)
        if sort:
            params["sort"] = sort
        return await self._request("package_search", params)

    async def package_show(self, id: str) -> dict[str, Any]:
        return await self._request("package_show", {"id": id})

    async def resource_show(self, id: str) -> dict[str, Any]:
        return await self._request("resource_show", {"id": id})

    async def datastore_search(
        self,
        resource_id: str,
        filters: dict[str, Any] | None = None,
        fields: list[str] | None = None,
        sort: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        import json
        params: dict[str, Any] = {
            "resource_id": resource_id,
            "limit": limit,
            "offset": offset,
        }
        if filters:
            params["filters"] = json.dumps(filters)
        if fields:
            params["fields"] = ",".join(fields)
        if sort:
            params["sort"] = sort
        return await self._request("datastore_search", params)

    MAX_RECORDS = 500_000

    async def datastore_search_all(
        self,
        resource_id: str,
        filters: dict[str, Any] | None = None,
        fields: list[str] | None = None,
        sort: str | None = None,
        page_size: int = 1000,
    ) -> dict[str, Any]:
        """Auto-paginate datastore_search until all records are collected.

        Returns ``{"records", "fields", "total", "truncated"}``. ``truncated``
        is True when the result is known or suspected to be incomplete: the
        MAX_RECORDS cap was reached with more rows available, or the portal
        stopped returning rows before its own ``total`` was reached. Callers
        must tell the user — a silently shortened table gives wrong answers.

        ``total`` is the portal's figure when it reports one. Some responses
        carry no ``total``; paging then continues until a short page, and the
        number of rows fetched is reported as the total.
        """
        all_records = []
        result_fields = None
        offset = 0
        total = None
        truncated = False
        while True:
            result = await self.datastore_search(
                resource_id=resource_id,
                filters=filters,
                fields=fields,
                sort=sort,
                limit=page_size,
                offset=offset,
            )
            if result_fields is None:
                result_fields = result.get("fields", [])
            if total is None and isinstance(result.get("total"), int):
                total = result["total"]
            records = result.get("records", [])
            all_records.extend(records)
            if total is not None and len(all_records) >= total:
                break
            if len(records) < page_size:
                # Last page. If the portal promised more rows than it
                # delivered, the copy is incomplete.
                truncated = total is not None and len(all_records) < total
                break
            if len(all_records) >= self.MAX_RECORDS:
                # More may follow (the page was full and the total, if known,
                # has not been reached), but we stop here.
                truncated = True
                logger.warning(
                    "datastore_search_all hit %d record cap for resource %s (total: %s)",
                    self.MAX_RECORDS, resource_id, total,
                )
                break
            offset += page_size
        return {
            "records": all_records,
            "fields": result_fields,
            "total": total if total is not None else len(all_records),
            "truncated": truncated,
        }

    async def datastore_sql(self, sql: str) -> dict[str, Any]:
        return await self._request("datastore_search_sql", {"sql": sql})

    async def tag_list(self, query: str | None = None, all_fields: bool = False) -> list:
        params: dict[str, Any] = {"all_fields": all_fields}
        if query:
            params["query"] = query
        return await self._request("tag_list", params)

    async def organization_list(
        self,
        sort: str = "package_count desc",
        all_fields: bool = False,
        include_dataset_count: bool = True,
    ) -> list:
        return await self._request("organization_list", {
            "sort": sort,
            "all_fields": all_fields,
            "include_dataset_count": include_dataset_count,
        })


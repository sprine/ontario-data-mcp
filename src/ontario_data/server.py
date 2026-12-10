from __future__ import annotations

import os
import sys
from contextlib import asynccontextmanager
from importlib.metadata import version

import httpx
from fastmcp import FastMCP
from mcp.types import ToolAnnotations

from ontario_data.cache import CacheManager
from ontario_data.logging_config import setup_logging
from ontario_data.portals import PORTALS

# When loaded via `fastmcp run server.py`, this module is registered as
# "server_module" instead of "ontario_data.server".  The tool modules do
# `from ontario_data.server import mcp`, which would create a *second*
# FastMCP instance and register all tools there — leaving the instance
# that fastmcp actually serves with zero tools.
# Fix: ensure this module is always reachable as "ontario_data.server".
sys.modules.setdefault("ontario_data.server", sys.modules[__name__])


@asynccontextmanager
async def lifespan(server):
    logger = setup_logging()
    logger.info("Ontario Data MCP server starting")
    http_client = httpx.AsyncClient(
        timeout=float(os.environ.get("ONTARIO_DATA_TIMEOUT", "30"))
    )
    cache = CacheManager()
    cache.initialize()
    portal_clients: dict = {}
    try:
        yield {
            "http_client": http_client,
            "portal_configs": PORTALS,
            "portal_clients": portal_clients,
            "cache": cache,
        }
    finally:
        # Runs on errors and cancellation too, and one client failing to
        # close must not leave the others (or the shared HTTP client) open.
        try:
            for name, client in portal_clients.items():
                try:
                    await client.close()
                except Exception:  # keep closing the rest
                    logger.warning("Failed to close the %s portal client", name, exc_info=True)
        finally:
            await http_client.aclose()
            logger.info("Ontario Data MCP server stopped")


READONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False)
DESTRUCTIVE = ToolAnnotations(readOnlyHint=False, destructiveHint=True)

mcp = FastMCP(
    "Ontario Data Catalogue",
    instructions=(
        "Search, download, cache, and analyze datasets from Ontario-region open data portals "
        "(Ontario, Toronto, Ottawa, Waterloo, Kitchener, Region of Waterloo).\n\n"
        "All searches fan out to every portal by default — no need to select a portal.\n"
        "Dataset and resource IDs are prefixed with their portal (e.g. toronto:abc123).\n"
        "To narrow a search to one portal, use the optional portal parameter.\n\n"
        "Cross-portal analysis: download datasets from multiple portals, "
        "then JOIN them in DuckDB via query_cached.\n\n"
        "Key guidelines:\n"
        "- Prefer download_resource + query_cached over sql_query (avoids remote API rate limits)\n"
        "- Text columns that are entirely numeric are cast to DOUBLE at download time; "
        "columns with markers like '<5' or leading zeros stay text (see type_conversions "
        "in the download_resource response)\n"
        "- Use SUM(quantity_col) not COUNT(*) when rows have a count/quantity column\n"
        "- Check unit columns before comparing datasets (e.g. mg/L vs µg/L)\n"
        "- Column names may vary across resources — always check with get_resource_schema\n"
        "- Some resources are XLSX-only: downloadable but not queryable via remote datastore API\n"
        "- After making a data claim, call validate_result with the SQL and claim text to verify accuracy"
    ),
    version=version("ontario-data-mcp"),
    lifespan=lifespan,
)

# Import tool modules to register them with the server
from ontario_data import (
    prompts,  # noqa: F401
    resources,  # noqa: F401
)
from ontario_data.tools import (
    discovery,  # noqa: F401
    geospatial,  # noqa: F401
    metadata,  # noqa: F401
    quality,  # noqa: F401
    querying,  # noqa: F401
    retrieval,  # noqa: F401
    validation,  # noqa: F401
)

if __name__ == "__main__":
    mcp.run()

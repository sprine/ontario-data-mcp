import asyncio
from unittest.mock import AsyncMock, MagicMock

import duckdb
import pytest

from ontario_data import utils
from ontario_data.cache import CacheManager
from ontario_data.portals import PORTALS

_real_sleep = asyncio.sleep


def pytest_addoption(parser):
    parser.addoption("--live", action="store_true", default=False, help="Run live API tests")


def pytest_collection_modifyitems(config, items):
    if config.getoption("--live"):
        # --live passed: remove the 'live' skip so live tests run
        return
    skip_live = pytest.mark.skip(reason="needs --live option to run")
    for item in items:
        if "live" in item.keywords:
            item.add_marker(skip_live)


@pytest.fixture(autouse=True)
def isolate_cache_dir(tmp_path, monkeypatch):
    """Ensure all tests use an isolated cache directory, never production."""
    test_cache = str(tmp_path / "ontario_test_cache")
    monkeypatch.setenv("ONTARIO_DATA_CACHE_DIR", test_cache)


@pytest.fixture(autouse=True)
def no_extension_downloads(monkeypatch):
    """Never download DuckDB extensions during tests.

    Each failed INSTALL costs about half a second offline, and every
    CacheManager.initialize() used to attempt two of them. Extensions that
    are built in or already installed still load.
    """
    def _refuse(conn, name):
        raise duckdb.IOException(f"extension downloads are disabled in tests ({name})")

    monkeypatch.setattr(CacheManager, "_install_extension", staticmethod(_refuse))


@pytest.fixture(autouse=True)
def no_dns_lookups(request, monkeypatch):
    """Never resolve host names during tests.

    fetch_bounded checks where a download URL resolves to; offline that
    lookup only costs time. An empty answer means "unknown", which leaves the
    request to the (mock) transport. Tests of the host check patch
    _resolve_host themselves. Live tests keep real lookups.
    """
    if request.node.get_closest_marker("live"):
        return

    async def _unknown(host, port):
        return []

    monkeypatch.setattr(utils, "_resolve_host", _unknown)


@pytest.fixture(autouse=True)
def no_real_sleep(monkeypatch):
    """Turn retry backoff and rate-limit waits into a bare event-loop yield.

    Tests that care about the requested delays patch asyncio.sleep
    themselves and inspect the calls; this only stops the others from
    actually waiting.
    """
    async def _yield_only(delay, result=None):
        return await _real_sleep(0, result)

    monkeypatch.setattr(asyncio, "sleep", _yield_only)


@pytest.fixture
def tmp_cache_dir(tmp_path):
    """Temporary cache directory for tests."""
    return str(tmp_path / "ontario_data_cache")


@pytest.fixture
def duckdb_conn(tmp_path):
    """In-memory DuckDB connection for tests."""
    conn = duckdb.connect(str(tmp_path / "test.duckdb"))
    yield conn
    conn.close()


@pytest.fixture
def make_portal_context():
    """Factory fixture: create a mock MCP context with full portal state."""
    def _make(portal_clients=None):
        state = {
            "cache": MagicMock(),
            "http_client": MagicMock(),
            "portal_configs": PORTALS,
            "portal_clients": portal_clients or {},
        }
        ctx = MagicMock()
        ctx.lifespan_context = state
        ctx.report_progress = AsyncMock()
        return ctx
    return _make

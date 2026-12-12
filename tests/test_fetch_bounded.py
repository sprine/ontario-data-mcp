import httpx
import pytest

from ontario_data.utils import DownloadTooLargeError, fetch_bounded


def _client(body: bytes, headers=None) -> httpx.AsyncClient:
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=body, headers=headers))
    return httpx.AsyncClient(transport=transport)


async def test_returns_body_under_cap():
    async with _client(b"a,b\n1,2\n") as c:
        assert await fetch_bounded(c, "https://x/f.csv", max_bytes=100) == b"a,b\n1,2\n"


async def test_rejects_body_over_cap():
    async with _client(b"x" * 1000) as c:
        with pytest.raises(DownloadTooLargeError):
            await fetch_bounded(c, "https://x/f.csv", max_bytes=100)


@pytest.mark.parametrize("url", [
    "file:///etc/passwd",
    "ftp://example.com/data.csv",
    "gopher://example.com/x",
    "data:text/csv,a,b",
    "/etc/passwd",
    "example.com/data.csv",
    "",
])
async def test_rejects_non_http_schemes_without_requesting(url):
    requested = []

    def handler(req):
        requested.append(req)
        return httpx.Response(200, content=b"x")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        with pytest.raises(ValueError, match="only http and https"):
            await fetch_bounded(c, url)
    assert requested == []


@pytest.mark.parametrize("url", ["http://x/f.csv", "HTTPS://x/f.csv"])
async def test_accepts_http_and_https(url):
    async with _client(b"ok") as c:
        assert await fetch_bounded(c, url) == b"ok"


# --- Host check: local and private-network addresses are refused ----------

from ontario_data import utils  # noqa: E402
from ontario_data.utils import BlockedHostError  # noqa: E402


def _recording_client(handler=None):
    requested = []

    def _handler(req):
        requested.append(str(req.url))
        return handler(req) if handler else httpx.Response(200, content=b"ok")

    return httpx.AsyncClient(transport=httpx.MockTransport(_handler)), requested


@pytest.mark.parametrize("url", [
    "http://localhost/data.csv",
    "http://api.localhost:8080/data.csv",
    "http://127.0.0.1/data.csv",
    "http://10.1.2.3/data.csv",
    "http://172.16.0.5/data.csv",
    "http://192.168.1.10/data.csv",
    "http://169.254.169.254/latest/meta-data/",
    "http://0.0.0.0/data.csv",
    "http://[::1]/data.csv",
    "http://[fd00::1]/data.csv",
    "http://[::ffff:127.0.0.1]/data.csv",
])
async def test_rejects_private_addresses_without_requesting(url):
    client, requested = _recording_client()
    async with client:
        with pytest.raises(BlockedHostError, match="local or private-network"):
            await fetch_bounded(client, url)
    assert requested == []


async def test_rejects_a_name_that_resolves_to_a_private_address(monkeypatch):
    async def _resolve(host, port):
        return ["10.0.0.7"] if host == "intranet.example" else ["93.184.215.14"]

    monkeypatch.setattr(utils, "_resolve_host", _resolve)
    client, requested = _recording_client()
    async with client:
        with pytest.raises(BlockedHostError):
            await fetch_bounded(client, "https://intranet.example/data.csv")
        assert await fetch_bounded(client, "https://data.example/data.csv") == b"ok"
    assert requested == ["https://data.example/data.csv"]


async def test_rejects_a_redirect_to_a_private_address():
    def handler(req):
        if req.url.host == "portal.example":
            return httpx.Response(302, headers={"location": "http://169.254.169.254/latest/"})
        return httpx.Response(200, content=b"secret")

    client, requested = _recording_client(handler)
    async with client:
        with pytest.raises(BlockedHostError):
            await fetch_bounded(client, "https://portal.example/file.csv")
    assert requested == ["https://portal.example/file.csv"]


async def test_follows_a_redirect_to_a_public_host():
    def handler(req):
        if req.url.host == "portal.example":
            return httpx.Response(301, headers={"location": "https://files.example/real.csv"})
        return httpx.Response(200, content=b"a,b\n1,2\n")

    client, requested = _recording_client(handler)
    async with client:
        assert await fetch_bounded(client, "https://portal.example/file.csv") == b"a,b\n1,2\n"
    assert requested == ["https://portal.example/file.csv", "https://files.example/real.csv"]


async def test_relative_redirect_is_resolved_against_the_current_url():
    def handler(req):
        if req.url.path == "/start":
            return httpx.Response(302, headers={"location": "/end"})
        return httpx.Response(200, content=b"done")

    client, requested = _recording_client(handler)
    async with client:
        assert await fetch_bounded(client, "https://portal.example/start") == b"done"
    assert requested == ["https://portal.example/start", "https://portal.example/end"]


async def test_redirect_loop_is_cut_off():
    def handler(req):
        return httpx.Response(302, headers={"location": "https://portal.example/again"})

    client, requested = _recording_client(handler)
    async with client:
        with pytest.raises(ValueError, match="redirected more than"):
            await fetch_bounded(client, "https://portal.example/again")
    assert len(requested) == utils.MAX_DOWNLOAD_REDIRECTS + 1


async def test_private_hosts_can_be_allowed(monkeypatch):
    monkeypatch.setenv("ONTARIO_DATA_ALLOW_PRIVATE_HOSTS", "1")
    client, requested = _recording_client()
    async with client:
        assert await fetch_bounded(client, "http://192.168.1.10/data.csv") == b"ok"
    assert requested == ["http://192.168.1.10/data.csv"]


async def test_public_ip_literal_is_allowed():
    client, _ = _recording_client()
    async with client:
        assert await fetch_bounded(client, "https://8.8.8.8/data.csv") == b"ok"

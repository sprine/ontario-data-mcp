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

"""Photo download restrictions."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch


from custom_components.fermax_duoxme import api as api_mod
from custom_components.fermax_duoxme.api import FermaxDuoxmeClient, FermaxTokens

JPEG = b"\xff\xd8\xff" + b"0" * 100


class _Resp:
    def __init__(self, body, status=200, headers=None):
        self.status = status
        self.headers = headers or {}
        self.content_length = len(body)
        self.content = MagicMock()

        async def chunks(_n):
            for i in range(0, len(body), 1024):
                yield body[i : i + 1024]

        self.content.iter_chunked = chunks

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


def _client(session):
    return FermaxDuoxmeClient(session, FermaxTokens("a", "r", 9e12))


async def _photo(url, session):
    client = _client(session)
    with patch.object(client, "_request", AsyncMock(return_value={"url": url})):
        return await client.async_get_call_photo("p1")


async def test_https_url_is_downloaded():
    session = MagicMock()
    session.get = MagicMock(return_value=_Resp(JPEG))
    assert await _photo("https://cdn.example.com/p.jpg", session) == JPEG


async def test_plain_http_and_private_hosts_are_refused():
    session = MagicMock()
    for url in ("http://cdn.example.com/p.jpg", "https://192.168.1.5/p.jpg",
                "https://127.0.0.1/p.jpg", "https://localhost/p.jpg"):
        assert await _photo(url, session) is None
    session.get.assert_not_called()


async def test_oversized_photo_is_refused(monkeypatch):
    monkeypatch.setattr(api_mod, "MAX_PHOTO_BYTES", 500)
    session = MagicMock()
    big = _Resp(b"\xff\xd8\xff" + b"0" * 2000)
    big.content_length = None  # force the streamed check
    session.get = MagicMock(return_value=big)
    assert await _photo("https://cdn.example.com/p.jpg", session) is None


async def test_redirect_to_http_is_refused():
    session = MagicMock()
    session.get = MagicMock(
        return_value=_Resp(b"", 302, {"Location": "http://evil.example.com/x"})
    )
    assert await _photo("https://cdn.example.com/p.jpg", session) is None
    assert session.get.call_count == 1

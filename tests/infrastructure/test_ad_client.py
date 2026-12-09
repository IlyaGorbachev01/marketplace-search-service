import httpx
import pytest

from src.application.exceptions import AdFetchError
from src.application.ports.ad_source import AdSnapshot
from src.infrastructure.http.ad_client import AdServiceAdSource
from src.tracing import TRACE_HEADER, trace_scope

AD_RESPONSE = {
    "id": 7,
    "title": "MacBook Pro",
    "description": "16 inch",
    "price": 120000,
    "category": "Электроника",
    "city": "Москва",
    "status": "active",
}


async def test_get_ad_request_carries_trace_id() -> None:
    captured: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["trace_id"] = request.headers.get(TRACE_HEADER, "")
        return httpx.Response(200, json=AD_RESPONSE)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        source = AdServiceAdSource(client, "http://ads")
        with trace_scope("trace-9"):
            snapshot = await source.get(7)

    assert snapshot == AdSnapshot(
        ad_id=7,
        title="MacBook Pro",
        description="16 inch",
        price=120000,
        category="Электроника",
        city="Москва",
        status="active",
    )
    assert captured["trace_id"] == "trace-9"


async def test_get_ad_request_without_scope_has_no_trace_header() -> None:
    captured: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["trace_id"] = request.headers.get(TRACE_HEADER, "")
        return httpx.Response(200, json=AD_RESPONSE)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        source = AdServiceAdSource(client, "http://ads")
        await source.get(7)

    assert captured["trace_id"] == ""


async def test_get_ad_returns_none_on_404() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"detail": "Not found"})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        source = AdServiceAdSource(client, "http://ads")
        snapshot = await source.get(999)

    assert snapshot is None


async def test_get_ad_raises_on_server_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"detail": "Internal Server Error"})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        source = AdServiceAdSource(client, "http://ads")

        with pytest.raises(AdFetchError):
            await source.get(7)

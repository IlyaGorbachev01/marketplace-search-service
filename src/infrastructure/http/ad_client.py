import logging
import urllib.parse

import httpx

from src.application.exceptions import AdFetchError
from src.application.ports.ad_source import AdSnapshot, AdSource
from src.tracing import trace_headers

logger = logging.getLogger(__name__)


class AdServiceAdSource(AdSource):
    def __init__(self, client: httpx.AsyncClient, base_url: str) -> None:
        self._client = client
        self._base_url = base_url

    async def get(self, ad_id: int) -> AdSnapshot | None:
        url = urllib.parse.urljoin(self._base_url, f"internal/ads/{ad_id}")
        try:
            resp = await self._client.get(url, headers=trace_headers())
        except httpx.HTTPError as exc:
            logger.warning("failed to fetch ad %s: %s", ad_id, exc)
            raise AdFetchError(f"failed to fetch ad {ad_id}") from exc
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            logger.warning(
                "failed to fetch ad %s: status=%s",
                ad_id,
                resp.status_code,
            )
            raise AdFetchError(f"failed to fetch ad {ad_id}: {resp.status_code}")
        data = resp.json()
        return AdSnapshot(
            ad_id=data["id"],
            title=data["title"],
            description=data["description"],
            price=data["price"],
            category=data["category"],
            city=data["city"],
            status=data["status"],
        )

from src.application.events import AdEvent
from src.application.ports.usecases import IndexAdPort, RemoveAdPort


class HandleAdEvent:
    def __init__(self, index_ad: IndexAdPort, remove_ad: RemoveAdPort) -> None:
        self._index_ad = index_ad
        self._remove_ad = remove_ad

    async def execute(self, event: AdEvent) -> str:
        if event.kind == "ad.deleted":
            await self._remove_ad.execute(event.ad_id)
            return "removed"
        await self._index_ad.execute(event.ad_id)
        return "indexed"

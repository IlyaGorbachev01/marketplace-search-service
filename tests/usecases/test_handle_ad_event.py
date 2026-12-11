import pytest

from src.application.events import AdEvent
from src.application.ports.usecases import IndexAdPort, RemoveAdPort
from src.application.usecases.handle_ad_event import HandleAdEvent


class RecordingIndexAd(IndexAdPort):
    def __init__(self) -> None:
        self.calls: list[int] = []

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)


class RecordingRemoveAd(RemoveAdPort):
    def __init__(self) -> None:
        self.calls: list[int] = []

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)


@pytest.mark.parametrize("kind", ["ad.created", "ad.updated", "ad.moderated"])
async def test_handle_ad_event_indexes_active_events(kind: str) -> None:
    index = RecordingIndexAd()
    remove = RecordingRemoveAd()
    handler = HandleAdEvent(index, remove)

    outcome = await handler.execute(AdEvent(kind=kind, ad_id=42))

    assert outcome == "indexed"
    assert index.calls == [42]
    assert remove.calls == []


async def test_handle_ad_event_removes_deleted_ad() -> None:
    index = RecordingIndexAd()
    remove = RecordingRemoveAd()
    handler = HandleAdEvent(index, remove)

    outcome = await handler.execute(AdEvent(kind="ad.deleted", ad_id=42))

    assert outcome == "removed"
    assert index.calls == []
    assert remove.calls == [42]

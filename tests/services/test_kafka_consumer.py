import uuid
from dataclasses import dataclass, field
from typing import Any

from src.application.ports.usecases import IndexAdPort, RemoveAdPort
from src.application.services.kafka_ads_consumer import (
    KafkaAdsConsumer,
    trace_id_from_headers,
)
from src.metrics import build_metrics
from src.tracing import get_trace_id


@dataclass
class FakeMessage:
    value: dict[str, Any]
    headers: list[tuple[str, bytes]] = field(default_factory=list)


class FakeConsumer:
    def __init__(self, messages: list[FakeMessage]) -> None:
        self._messages = list(messages)
        self.commit_count = 0

    def __aiter__(self) -> "FakeConsumer":
        return self

    async def __anext__(self) -> FakeMessage:
        if not self._messages:
            raise StopAsyncIteration
        return self._messages.pop(0)

    async def commit(self) -> None:
        self.commit_count += 1


class RecordingIndexAd(IndexAdPort):
    def __init__(self) -> None:
        self.calls: list[int] = []
        self.trace_ids: list[str | None] = []

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)
        self.trace_ids.append(get_trace_id())


class RecordingRemoveAd(RemoveAdPort):
    def __init__(self) -> None:
        self.calls: list[int] = []
        self.trace_ids: list[str | None] = []

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)
        self.trace_ids.append(get_trace_id())


class FailingIndexAd(IndexAdPort):
    async def execute(self, ad_id: int) -> None:
        raise RuntimeError("index failed")


def created(
    ad_id: int = 7,
    headers: list[tuple[str, bytes]] | None = None,
) -> FakeMessage:
    return FakeMessage(
        value={"event": "ad.created", "payload": {"ad_id": ad_id}},
        headers=headers or [],
    )


def moderated(
    ad_id: int = 8,
    status: str = "blocked",
    headers: list[tuple[str, bytes]] | None = None,
) -> FakeMessage:
    return FakeMessage(
        value={
            "event": "ad.moderated",
            "payload": {"ad_id": ad_id, "status": status},
        },
        headers=headers or [],
    )


def test_trace_id_from_headers() -> None:
    assert trace_id_from_headers([("X-Trace-Id", b"trace-1")]) == "trace-1"
    assert trace_id_from_headers([("x-trace-id", b" trace-2 ")]) == "trace-2"
    assert trace_id_from_headers([("X-Trace-Id", b"   ")]) is None
    assert trace_id_from_headers([("Other", b"value")]) is None
    assert trace_id_from_headers(None) is None


async def test_consumer_uses_trace_id_from_kafka_header() -> None:
    consumer = FakeConsumer([created(headers=[("X-Trace-Id", b"trace-10")])])
    index_ad = RecordingIndexAd()

    await KafkaAdsConsumer(consumer, index_ad, RecordingRemoveAd()).run()

    assert index_ad.calls == [7]
    assert index_ad.trace_ids == ["trace-10"]
    assert consumer.commit_count == 1
    assert get_trace_id() is None


async def test_consumer_generates_trace_id_without_header() -> None:
    consumer = FakeConsumer([created()])
    index_ad = RecordingIndexAd()

    await KafkaAdsConsumer(consumer, index_ad, RecordingRemoveAd()).run()

    assert uuid.UUID(index_ad.trace_ids[0]).version == 4
    assert get_trace_id() is None


async def test_consumer_resets_trace_between_messages() -> None:
    consumer = FakeConsumer(
        [
            created(ad_id=1, headers=[("X-Trace-Id", b"trace-1")]),
            created(ad_id=2),
        ]
    )
    index_ad = RecordingIndexAd()

    await KafkaAdsConsumer(consumer, index_ad, RecordingRemoveAd()).run()

    first, second = index_ad.trace_ids
    assert first == "trace-1"
    assert second != "trace-1"
    assert uuid.UUID(second).version == 4
    assert get_trace_id() is None


async def test_consumer_handles_deleted_event() -> None:
    consumer = FakeConsumer(
        [
            FakeMessage(
                value={"event": "ad.deleted", "payload": {"ad_id": 5}},
                headers=[("X-Trace-Id", b"trace-5")],
            )
        ]
    )
    remove_ad = RecordingRemoveAd()

    await KafkaAdsConsumer(consumer, RecordingIndexAd(), remove_ad).run()

    assert remove_ad.calls == [5]
    assert remove_ad.trace_ids == ["trace-5"]
    assert consumer.commit_count == 1


async def test_consumer_handles_moderated_event_indexes_ad() -> None:
    consumer = FakeConsumer([moderated(ad_id=8, status="blocked")])
    index_ad = RecordingIndexAd()

    await KafkaAdsConsumer(consumer, index_ad, RecordingRemoveAd()).run()

    assert index_ad.calls == [8]
    assert consumer.commit_count == 1


async def test_consumer_handles_moderated_event_approves_and_indexes_ad() -> None:
    consumer = FakeConsumer([moderated(ad_id=9, status="active")])
    index_ad = RecordingIndexAd()

    await KafkaAdsConsumer(consumer, index_ad, RecordingRemoveAd()).run()

    assert index_ad.calls == [9]
    assert consumer.commit_count == 1


async def test_consumer_skips_failed_message_without_commit() -> None:
    consumer = FakeConsumer([created()])

    await KafkaAdsConsumer(consumer, FailingIndexAd(), RecordingRemoveAd()).run()

    assert consumer.commit_count == 0
    assert get_trace_id() is None


async def test_consumer_commits_only_successful_messages() -> None:
    consumer = FakeConsumer(
        [
            created(ad_id=1),
            created(ad_id=2, headers=[("X-Trace-Id", b"t")]),
        ]
    )
    index_ad = RecordingIndexAd()

    class FailFirstIndexAd(IndexAdPort):
        async def execute(self, ad_id: int) -> None:
            if ad_id == 1:
                raise RuntimeError("fail")
            await index_ad.execute(ad_id)

    await KafkaAdsConsumer(consumer, FailFirstIndexAd(), RecordingRemoveAd()).run()

    assert index_ad.calls == [2]
    assert consumer.commit_count == 1


async def test_consumer_reports_kafka_metrics() -> None:
    metrics = build_metrics()
    consumer = FakeConsumer([created(ad_id=1), created(ad_id=2)])
    relay = KafkaAdsConsumer(
        consumer,
        FailingIndexAd(),
        RecordingRemoveAd(),
        metrics=metrics,
    )

    await relay.run()

    assert metrics.kafka_errors.value(stage="handle") == 2
    assert metrics.kafka_events.render() == [
        "# HELP search_kafka_events_total Kafka-события Ad, обработанные Search.",
        "# TYPE search_kafka_events_total counter",
    ]


async def test_consumer_reports_successful_event_metric() -> None:
    metrics = build_metrics()
    consumer = FakeConsumer([created(ad_id=1), moderated(ad_id=2)])

    await KafkaAdsConsumer(
        consumer,
        RecordingIndexAd(),
        RecordingRemoveAd(),
        metrics=metrics,
    ).run()

    assert metrics.kafka_events.value(event="ad.created", outcome="indexed") == 1
    assert metrics.kafka_events.value(event="ad.moderated", outcome="indexed") == 1
    assert metrics.kafka_errors.value(stage="handle") == 0

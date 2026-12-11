import asyncio
import json
import uuid

import pytest

from src.application.ports.message_consumer import KafkaMessage
from src.application.ports.usecases import IndexAdPort, RemoveAdPort
from src.application.usecases.handle_ad_event import HandleAdEvent
from src.metrics import SearchMetrics, build_metrics
from src.presentation.kafka.ad_events_consumer import AdEventsConsumer
from src.tracing import get_trace_id


def message(
    event: str = "ad.created",
    ad_id: int = 7,
    offset: int = 0,
    headers: list[tuple[str, bytes]] | None = None,
) -> KafkaMessage:
    return KafkaMessage(
        topic="ads",
        partition=1,
        offset=offset,
        value=json.dumps({"event": event, "payload": {"ad_id": ad_id}}).encode(),
        headers=headers or [],
    )


class FakeConsumer:
    def __init__(self, messages: list[KafkaMessage]) -> None:
        self._messages = list(messages)
        self.committed: list[KafkaMessage] = []
        self.commit_error: Exception | None = None

    def __aiter__(self) -> "FakeConsumer":
        return self

    async def __anext__(self) -> KafkaMessage:
        if not self._messages:
            raise StopAsyncIteration
        return self._messages.pop(0)

    async def commit(self, message: KafkaMessage) -> None:
        if self.commit_error is not None:
            raise self.commit_error
        self.committed.append(message)


class RecordingIndexAd(IndexAdPort):
    def __init__(self) -> None:
        self.calls: list[int] = []
        self.trace_ids: list[str | None] = []
        self.failures = 0

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)
        self.trace_ids.append(get_trace_id())
        if self.failures > 0:
            self.failures -= 1
            raise RuntimeError("index failed")


class RecordingRemoveAd(RemoveAdPort):
    def __init__(self) -> None:
        self.calls: list[int] = []
        self.trace_ids: list[str | None] = []

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)
        self.trace_ids.append(get_trace_id())


async def no_sleep(_: float) -> None:
    return None


def build(
    messages: list[KafkaMessage],
    index_ad: RecordingIndexAd | None = None,
    remove_ad: RecordingRemoveAd | None = None,
    metrics: SearchMetrics | None = None,
    max_attempts: int = 3,
) -> tuple[AdEventsConsumer, FakeConsumer]:
    consumer = FakeConsumer(messages)
    handle_ad_event = HandleAdEvent(
        index_ad=index_ad or RecordingIndexAd(),
        remove_ad=remove_ad or RecordingRemoveAd(),
    )
    events_consumer = AdEventsConsumer(
        consumer=consumer,
        handle_ad_event=handle_ad_event,
        metrics=metrics,
        max_attempts=max_attempts,
        sleep=no_sleep,
    )
    return events_consumer, consumer


async def test_consumer_commits_successful_message_offset() -> None:
    index = RecordingIndexAd()
    msg = message(event="ad.created", ad_id=7, offset=41)
    events_consumer, consumer = build([msg], index)

    await events_consumer.run()

    assert index.calls == [7]
    assert consumer.committed == [msg]


async def test_consumer_handles_deleted_event() -> None:
    index = RecordingIndexAd()
    remove = RecordingRemoveAd()
    msg = message(event="ad.deleted", ad_id=5, offset=3)
    events_consumer, consumer = build([msg], index, remove)

    await events_consumer.run()

    assert index.calls == []
    assert remove.calls == [5]
    assert consumer.committed == [msg]


async def test_consumer_uses_trace_id_from_kafka_header() -> None:
    index = RecordingIndexAd()
    msg = message(headers=[("X-Trace-Id", b"trace-10")])
    events_consumer, consumer = build([msg], index)

    await events_consumer.run()

    assert index.trace_ids == ["trace-10"]
    assert consumer.committed == [msg]
    assert get_trace_id() is None


async def test_consumer_generates_trace_id_without_header() -> None:
    index = RecordingIndexAd()
    events_consumer, _ = build([message()], index)

    await events_consumer.run()

    assert uuid.UUID(index.trace_ids[0]).version == 4
    assert get_trace_id() is None


async def test_consumer_resets_trace_between_messages() -> None:
    index = RecordingIndexAd()
    events_consumer, _ = build(
        [
            message(ad_id=1, headers=[("X-Trace-Id", b"trace-1")]),
            message(ad_id=2),
        ],
        index,
    )

    await events_consumer.run()

    first, second = index.trace_ids
    assert first == "trace-1"
    assert second != "trace-1"
    assert uuid.UUID(second).version == 4
    assert get_trace_id() is None


async def test_consumer_retries_transient_failure_and_commits_once() -> None:
    metrics = build_metrics()
    index = RecordingIndexAd()
    index.failures = 1
    msg = message()
    events_consumer, consumer = build([msg], index, metrics=metrics)

    await events_consumer.run()

    assert index.calls == [7, 7]
    assert consumer.committed == [msg]
    assert metrics.kafka_errors.value(stage="handle") == 1
    assert metrics.kafka_events.value(event="ad.created", outcome="retried") == 1
    assert metrics.kafka_events.value(event="ad.created", outcome="indexed") == 1


async def test_consumer_does_not_commit_message_after_failed_attempts() -> None:
    metrics = build_metrics()
    index = RecordingIndexAd()
    index.failures = 10
    msg = message()
    events_consumer, consumer = build(
        [msg],
        index,
        metrics=metrics,
        max_attempts=3,
    )

    with pytest.raises(RuntimeError, match="index failed"):
        await events_consumer.run()

    assert index.calls == [7, 7, 7]
    assert consumer.committed == []
    assert metrics.kafka_errors.value(stage="handle") == 3
    assert metrics.kafka_events.value(event="ad.created", outcome="retried") == 2
    assert metrics.kafka_events.value(event="ad.created", outcome="indexed") == 0


async def test_consumer_skips_poison_message_and_continues() -> None:
    metrics = build_metrics()
    index = RecordingIndexAd()
    poison = KafkaMessage(
        topic="ads",
        partition=1,
        offset=1,
        value=b"not-json",
        headers=[],
    )
    good = message(ad_id=9, offset=2)
    events_consumer, consumer = build([poison, good], index, metrics=metrics)

    await events_consumer.run()

    assert index.calls == [9]
    assert consumer.committed == [poison, good]
    assert metrics.kafka_errors.value(stage="parse") == 1
    assert metrics.kafka_events.value(event="unknown", outcome="skipped") == 1


async def test_consumer_skips_unknown_event_and_continues() -> None:
    metrics = build_metrics()
    index = RecordingIndexAd()
    unknown = message(event="ad.renamed", ad_id=4, offset=1)
    good = message(ad_id=9, offset=2)
    events_consumer, consumer = build([unknown, good], index, metrics=metrics)

    await events_consumer.run()

    assert index.calls == [9]
    assert consumer.committed == [unknown, good]
    assert metrics.kafka_errors.value(stage="parse") == 0
    assert metrics.kafka_events.value(event="ad.renamed", outcome="unknown") == 1


async def test_consumer_does_not_commit_when_commit_fails() -> None:
    metrics = build_metrics()
    events_consumer, consumer = build([message()], metrics=metrics)
    consumer.commit_error = RuntimeError("commit failed")

    with pytest.raises(RuntimeError, match="commit failed"):
        await events_consumer.run()

    assert consumer.committed == []
    assert metrics.kafka_errors.value(stage="commit") == 1


async def test_consumer_reports_successful_event_metrics() -> None:
    metrics = build_metrics()
    events_consumer, _ = build(
        [
            message(event="ad.created", ad_id=1),
            message(event="ad.moderated", ad_id=2),
        ],
        metrics=metrics,
    )

    await events_consumer.run()

    assert metrics.kafka_events.value(event="ad.created", outcome="indexed") == 1
    assert metrics.kafka_events.value(event="ad.moderated", outcome="indexed") == 1
    assert metrics.kafka_errors.value(stage="handle") == 0


class BlockingConsumer:
    def __init__(self) -> None:
        self.fetches = 0
        self.committed: list[KafkaMessage] = []

    def __aiter__(self) -> "BlockingConsumer":
        return self

    async def __anext__(self) -> KafkaMessage:
        self.fetches += 1
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def commit(self, message: KafkaMessage) -> None:
        self.committed.append(message)


class StopOnExecuteIndexAd(IndexAdPort):
    def __init__(self, stop: asyncio.Event) -> None:
        self._stop = stop
        self.calls: list[int] = []

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)
        self._stop.set()


class StopAndFailIndexAd(IndexAdPort):
    def __init__(self, stop: asyncio.Event) -> None:
        self._stop = stop
        self.calls: list[int] = []

    async def execute(self, ad_id: int) -> None:
        self.calls.append(ad_id)
        self._stop.set()
        raise RuntimeError("index failed")


def build_for_shutdown(
    consumer,
    index_ad: IndexAdPort,
    max_attempts: int = 3,
) -> AdEventsConsumer:
    return AdEventsConsumer(
        consumer=consumer,
        handle_ad_event=HandleAdEvent(index_ad, RecordingRemoveAd()),
        max_attempts=max_attempts,
        sleep=no_sleep,
    )


async def test_consumer_does_not_fetch_when_stop_already_set() -> None:
    consumer = BlockingConsumer()
    stop = asyncio.Event()
    stop.set()
    events_consumer = build_for_shutdown(consumer, RecordingIndexAd())

    await asyncio.wait_for(events_consumer.run(stop), timeout=1)

    assert consumer.fetches == 0
    assert consumer.committed == []


async def test_consumer_exits_when_stop_set_while_waiting_for_message() -> None:
    consumer = BlockingConsumer()
    stop = asyncio.Event()
    events_consumer = build_for_shutdown(consumer, RecordingIndexAd())
    task = asyncio.create_task(events_consumer.run(stop))

    while consumer.fetches == 0:
        await asyncio.sleep(0)
    stop.set()

    await asyncio.wait_for(task, timeout=1)

    assert consumer.fetches == 1
    assert consumer.committed == []


async def test_consumer_finishes_current_message_and_exits_on_stop() -> None:
    stop = asyncio.Event()
    index = StopOnExecuteIndexAd(stop)
    first = message(ad_id=7, offset=1)
    second = message(ad_id=8, offset=2)
    consumer = FakeConsumer([first, second])
    events_consumer = AdEventsConsumer(
        consumer=consumer,
        handle_ad_event=HandleAdEvent(index, RecordingRemoveAd()),
        sleep=no_sleep,
    )

    await asyncio.wait_for(events_consumer.run(stop), timeout=1)

    assert index.calls == [7]
    assert consumer.committed == [first]


async def test_consumer_does_not_retry_or_commit_failed_message_on_shutdown() -> None:
    metrics = build_metrics()
    stop = asyncio.Event()
    index = StopAndFailIndexAd(stop)
    events_consumer = AdEventsConsumer(
        consumer=FakeConsumer([message()]),
        handle_ad_event=HandleAdEvent(index, RecordingRemoveAd()),
        metrics=metrics,
        max_attempts=3,
        sleep=no_sleep,
    )

    await asyncio.wait_for(events_consumer.run(stop), timeout=1)

    assert index.calls == [7]
    assert metrics.kafka_errors.value(stage="handle") == 1

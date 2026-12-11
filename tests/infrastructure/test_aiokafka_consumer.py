from aiokafka.structs import ConsumerRecord, TopicPartition

from src.application.ports.message_consumer import KafkaMessage
from src.infrastructure.messaging.aiokafka_consumer import (
    AiokafkaMessageConsumer,
)


class FakeRawConsumer:
    def __init__(self, record: ConsumerRecord) -> None:
        self._record = record
        self.commits: list[dict[TopicPartition, int]] = []
        self.started = False

    async def getone(self) -> ConsumerRecord:
        return self._record

    async def commit(self, offsets: dict[TopicPartition, int]) -> None:
        self.commits.append(offsets)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.started = False


def record(offset: int = 41) -> ConsumerRecord:
    return ConsumerRecord(
        topic="ads",
        partition=2,
        offset=offset,
        timestamp=0,
        timestamp_type=0,
        key=b"7",
        value=b'{"event": "ad.created", "payload": {"ad_id": 7}}',
        checksum=None,
        serialized_key_size=1,
        serialized_value_size=44,
        headers=[("X-Trace-Id", b"trace-10")],
    )


async def test_adapter_maps_record_to_message() -> None:
    adapter = AiokafkaMessageConsumer(FakeRawConsumer(record()))

    message = await adapter.__anext__()

    assert message == KafkaMessage(
        topic="ads",
        partition=2,
        offset=41,
        value=b'{"event": "ad.created", "payload": {"ad_id": 7}}',
        key=b"7",
        headers=[("X-Trace-Id", b"trace-10")],
    )


async def test_adapter_commits_next_offset_for_message_partition() -> None:
    raw = FakeRawConsumer(record(offset=41))
    adapter = AiokafkaMessageConsumer(raw)
    message = await adapter.__anext__()

    await adapter.commit(message)

    assert raw.commits == [{TopicPartition("ads", 2): 42}]


async def test_adapter_proxies_start_and_stop() -> None:
    raw = FakeRawConsumer(record())
    adapter = AiokafkaMessageConsumer(raw)

    await adapter.start()
    assert raw.started is True

    await adapter.stop()
    assert raw.started is False

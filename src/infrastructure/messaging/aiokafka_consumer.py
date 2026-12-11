from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord, TopicPartition

from src.application.ports.message_consumer import KafkaMessage


class AiokafkaMessageConsumer:
    """Адаптер AIOKafkaConsumer к порту MessageConsumer."""

    def __init__(self, consumer: AIOKafkaConsumer) -> None:
        self._consumer = consumer

    def __aiter__(self) -> "AiokafkaMessageConsumer":
        return self

    async def __anext__(self) -> KafkaMessage:
        record = await self._consumer.getone()
        return self._to_message(record)

    async def commit(self, message: KafkaMessage) -> None:
        tp = TopicPartition(message.topic, message.partition)
        await self._consumer.commit({tp: message.offset + 1})

    async def start(self) -> None:
        await self._consumer.start()

    async def stop(self) -> None:
        await self._consumer.stop()

    @staticmethod
    def _to_message(record: ConsumerRecord) -> KafkaMessage:
        return KafkaMessage(
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            value=record.value,
            key=record.key,
            headers=list(record.headers or []),
        )

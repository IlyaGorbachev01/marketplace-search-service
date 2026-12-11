from dataclasses import dataclass, field
from typing import Protocol


@dataclass(frozen=True)
class KafkaMessage:
    topic: str
    partition: int
    offset: int
    value: bytes | None
    key: bytes | None = None
    headers: list[tuple[str, bytes]] = field(default_factory=list)


class MessageConsumer(Protocol):
    def __aiter__(self) -> "MessageConsumer": ...

    async def __anext__(self) -> KafkaMessage: ...

    async def commit(self, message: KafkaMessage) -> None: ...

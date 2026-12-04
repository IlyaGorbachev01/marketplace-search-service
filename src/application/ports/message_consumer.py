from typing import Any, Protocol


class KafkaMessage(Protocol):
    value: dict[str, Any]
    headers: list[tuple[str, bytes]]


class MessageConsumer(Protocol):
    def __aiter__(self) -> "MessageConsumer": ...

    async def __anext__(self) -> KafkaMessage: ...

    async def commit(self) -> None: ...

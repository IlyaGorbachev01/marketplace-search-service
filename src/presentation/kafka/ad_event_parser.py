import json
from dataclasses import dataclass
from typing import Any, cast

from src.application.events import AdEvent, AdEventKind
from src.application.ports.message_consumer import KafkaMessage
from src.tracing import TRACE_HEADER

KNOWN_EVENTS: frozenset[str] = frozenset(
    {"ad.created", "ad.updated", "ad.moderated", "ad.deleted"}
)


class InvalidMessageError(Exception):
    """Сообщение не удалось разобрать; его можно только пропустить."""


class UnknownEventError(InvalidMessageError):
    def __init__(self, event: str | None) -> None:
        self.event = event
        super().__init__(f"unknown event type: {event!r}")


@dataclass(frozen=True)
class ParsedAdEvent:
    event: AdEvent
    trace_id: str | None


def _decode_header(value: bytes | str) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace").strip()
    return str(value).strip()


def trace_id_from_headers(
    headers: list[tuple[str, bytes]] | None,
) -> str | None:
    for key, value in headers or []:
        if key.lower() == TRACE_HEADER.lower():
            return _decode_header(value) or None
    return None


def _decode_value(value: bytes | None) -> dict[str, Any]:
    if value is None:
        raise InvalidMessageError("value is empty")
    try:
        decoded = value.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InvalidMessageError("value is not valid utf-8") from exc
    try:
        parsed = json.loads(decoded)
    except json.JSONDecodeError as exc:
        raise InvalidMessageError("value is not valid json") from exc
    if not isinstance(parsed, dict):
        raise InvalidMessageError("value is not a json object")
    return parsed


def parse_ad_event(message: KafkaMessage) -> ParsedAdEvent:
    """Разбирает сырое Kafka-сообщение в типизированное событие Ad."""
    value = _decode_value(message.value)
    event_name = value.get("event")
    if not isinstance(event_name, str) or event_name not in KNOWN_EVENTS:
        raise UnknownEventError(event_name if isinstance(event_name, str) else None)

    payload = value.get("payload") or {}
    ad_id = payload.get("ad_id") if isinstance(payload, dict) else None
    if not isinstance(ad_id, int) or isinstance(ad_id, bool):
        raise InvalidMessageError("payload.ad_id is missing or not an int")

    kind = cast(AdEventKind, event_name)
    return ParsedAdEvent(
        event=AdEvent(kind=kind, ad_id=ad_id),
        trace_id=trace_id_from_headers(message.headers),
    )

import json

import pytest

from src.application.ports.message_consumer import KafkaMessage
from src.presentation.kafka.ad_event_parser import (
    InvalidMessageError,
    UnknownEventError,
    parse_ad_event,
    trace_id_from_headers,
)


def message(
    value: dict | str | bytes,
    headers: list[tuple[str, bytes]] | None = None,
) -> KafkaMessage:
    if isinstance(value, dict):
        raw = json.dumps(value).encode("utf-8")
    elif isinstance(value, str):
        raw = value.encode("utf-8")
    else:
        raw = value
    return KafkaMessage(
        topic="ads",
        partition=0,
        offset=1,
        value=raw,
        headers=headers or [],
    )


def test_trace_id_from_headers() -> None:
    assert trace_id_from_headers([("X-Trace-Id", b"trace-1")]) == "trace-1"
    assert trace_id_from_headers([("x-trace-id", b" trace-2 ")]) == "trace-2"
    assert trace_id_from_headers([("X-Trace-Id", b"   ")]) is None
    assert trace_id_from_headers([("Other", b"value")]) is None
    assert trace_id_from_headers(None) is None


def test_parse_created_event() -> None:
    parsed = parse_ad_event(
        message(
            {"event": "ad.created", "payload": {"ad_id": 7}},
            headers=[("X-Trace-Id", b"trace-10")],
        )
    )

    assert parsed.event.kind == "ad.created"
    assert parsed.event.ad_id == 7
    assert parsed.trace_id == "trace-10"


@pytest.mark.parametrize(
    "event",
    ["ad.created", "ad.updated", "ad.moderated", "ad.deleted"],
)
def test_parse_known_events(event: str) -> None:
    parsed = parse_ad_event(message({"event": event, "payload": {"ad_id": 1}}))

    assert parsed.event.kind == event


def test_parse_unknown_event() -> None:
    with pytest.raises(UnknownEventError) as exc_info:
        parse_ad_event(message({"event": "ad.renamed", "payload": {"ad_id": 1}}))

    assert exc_info.value.event == "ad.renamed"


@pytest.mark.parametrize(
    "raw",
    [
        b"not-json",
        b"\xff\xfe",
        b"[]",
        b'"string"',
        b"null",
    ],
)
def test_parse_invalid_payload(raw: bytes) -> None:
    with pytest.raises(InvalidMessageError):
        parse_ad_event(message(raw))


def test_parse_tombstone_message() -> None:
    tombstone = KafkaMessage(
        topic="ads",
        partition=0,
        offset=1,
        value=None,
        headers=[],
    )

    with pytest.raises(InvalidMessageError):
        parse_ad_event(tombstone)


@pytest.mark.parametrize(
    "value",
    [
        {"event": "ad.created"},
        {"event": "ad.created", "payload": None},
        {"event": "ad.created", "payload": {"ad_id": "7"}},
        {"event": "ad.created", "payload": {"ad_id": True}},
        {"payload": {"ad_id": 7}},
    ],
)
def test_parse_message_without_valid_ad_id(value: dict) -> None:
    with pytest.raises(InvalidMessageError):
        parse_ad_event(message(value))

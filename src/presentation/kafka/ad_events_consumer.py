import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable

from src.application.events import AdEvent
from src.application.ports.message_consumer import KafkaMessage, MessageConsumer
from src.application.usecases.handle_ad_event import HandleAdEvent
from src.metrics import SearchMetrics
from src.metrics import metrics as default_metrics
from src.presentation.kafka.ad_event_parser import (
    InvalidMessageError,
    UnknownEventError,
    parse_ad_event,
)
from src.tracing import trace_scope

logger = logging.getLogger(__name__)

Sleep = Callable[[float], Awaitable[None]]


class AdEventsConsumer:
    """Читает события Ad из Kafka и передаёт их в application-слой.

    Сообщение подтверждается (commit) только после успешной обработки.
    Транзиентные ошибки повторяются ограниченное число раз; если попытки
    исчерпаны, консьюмер останавливается, не коммитя сообщение, — после
    рестарта оно будет прочитано заново (at-least-once).

    При остановке по сигналу (``run(stop=...)``) консьюмер перестаёт брать
    новые сообщения, но доводит текущее до конца и коммитит его. Если
    обработка всё же не удалась, сообщение остаётся незакоммиченным и будет
    прочитано новым инстансом.
    """

    def __init__(
        self,
        consumer: MessageConsumer,
        handle_ad_event: HandleAdEvent,
        metrics: SearchMetrics | None = None,
        max_attempts: int = 3,
        retry_backoff: float = 0.5,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        self._consumer = consumer
        self._handle_ad_event = handle_ad_event
        self._metrics = metrics or default_metrics
        self._max_attempts = max_attempts
        self._retry_backoff = retry_backoff
        self._sleep = sleep

    async def run(self, stop: asyncio.Event | None = None) -> None:
        while True:
            try:
                msg = await self._next_message(stop)
            except StopAsyncIteration:
                return
            if msg is None:
                return
            await self._process(msg, stop)
            if stop is not None and stop.is_set():
                return

    async def _next_message(
        self,
        stop: asyncio.Event | None,
    ) -> KafkaMessage | None:
        if stop is None:
            return await self._consumer.__anext__()
        if stop.is_set():
            return None

        next_message = asyncio.ensure_future(self._consumer.__anext__())
        stop_waiter = asyncio.ensure_future(stop.wait())
        try:
            done, _ = await asyncio.wait(
                {next_message, stop_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            next_message.cancel()
            stop_waiter.cancel()
            raise

        if next_message in done:
            stop_waiter.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stop_waiter
            try:
                return next_message.result()
            except StopAsyncIteration:
                return None

        next_message.cancel()
        with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
            await next_message
        return None

    async def _process(
        self,
        msg: KafkaMessage,
        stop: asyncio.Event | None = None,
    ) -> None:
        try:
            parsed = parse_ad_event(msg)
        except UnknownEventError as exc:
            self._metrics.kafka_events.inc(
                event=str(exc.event or "unknown"),
                outcome="unknown",
            )
            logger.warning("skip unknown event type %r: %s", exc.event, msg)
            await self._commit(msg)
            return
        except InvalidMessageError as exc:
            self._metrics.kafka_errors.inc(stage="parse")
            self._metrics.kafka_events.inc(event="unknown", outcome="skipped")
            logger.warning("skip invalid message: %s: %s", exc, msg)
            await self._commit(msg)
            return

        with trace_scope(parsed.trace_id):
            try:
                outcome = await self._handle_with_retries(
                    parsed.event,
                    msg,
                    stop,
                )
            except Exception:
                if stop is not None and stop.is_set():
                    logger.warning(
                        "shutdown requested, leaving message uncommitted: %s",
                        msg,
                    )
                    return
                raise
            self._metrics.kafka_events.inc(
                event=parsed.event.kind,
                outcome=outcome,
            )
            await self._commit(msg)

    async def _handle_with_retries(
        self,
        event: AdEvent,
        msg: KafkaMessage,
        stop: asyncio.Event | None = None,
    ) -> str:
        attempt = 1
        while True:
            try:
                return await self._handle_ad_event.execute(event)
            except Exception:
                self._metrics.kafka_errors.inc(stage="handle")
                shutting_down = stop is not None and stop.is_set()
                if attempt >= self._max_attempts or shutting_down:
                    logger.exception(
                        "failed to handle %s after %s attempts: %s",
                        event.kind,
                        attempt,
                        msg,
                    )
                    raise
                logger.warning(
                    "retrying %s (attempt %s/%s)",
                    event.kind,
                    attempt,
                    self._max_attempts,
                )
                self._metrics.kafka_events.inc(
                    event=event.kind,
                    outcome="retried",
                )
                await self._sleep(self._retry_backoff * 2 ** (attempt - 1))
                attempt += 1

    async def _commit(self, msg: KafkaMessage) -> None:
        try:
            await self._consumer.commit(msg)
        except Exception:
            self._metrics.kafka_errors.inc(stage="commit")
            raise

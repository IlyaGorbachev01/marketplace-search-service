import logging
import typing

from src.application.ports.message_consumer import MessageConsumer
from src.application.ports.usecases import IndexAdPort, RemoveAdPort
from src.tracing import TRACE_HEADER, trace_scope

logger = logging.getLogger(__name__)


def trace_id_from_headers(
    headers: list[tuple[str, bytes]] | None,
) -> str | None:
    for key, value in headers or []:
        if key.lower() == TRACE_HEADER.lower():
            trace_id = value.decode("utf-8", errors="replace").strip()
            return trace_id or None
    return None


class KafkaAdsConsumer:
    def __init__(
        self,
        consumer: MessageConsumer,
        index_ad: IndexAdPort,
        remove_ad: RemoveAdPort,
    ) -> None:
        self._consumer = consumer
        self._index_ad = index_ad
        self._remove_ad = remove_ad

    async def run(self) -> None:
        async for msg in self._consumer:
            trace_id = trace_id_from_headers(msg.headers)
            with trace_scope(trace_id):
                try:
                    await self._handle(msg.value)
                except Exception:
                    logger.exception("failed to handle message %s", msg)
                    continue
                await self._consumer.commit()

    async def _handle(self, value: dict[str, typing.Any]) -> None:
        event = value.get("event")
        payload = value.get("payload") or {}
        ad_id = payload.get("ad_id")
        if not isinstance(ad_id, int):
            logger.warning("skip message without ad_id: %s", value)
            return

        logger.info("%s ad_id=%s", event, ad_id)

        if event in ("ad.created", "ad.updated", "ad.moderated"):
            await self._index_ad.execute(ad_id)
        elif event == "ad.deleted":
            await self._remove_ad.execute(ad_id)
        else:
            logger.warning("unknown event type: %s", event)

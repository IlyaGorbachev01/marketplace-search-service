import asyncio
import signal

import httpx
from aiokafka import AIOKafkaConsumer

from src.application.usecases.handle_ad_event import HandleAdEvent
from src.application.usecases.index_ad import IndexAd
from src.application.usecases.remove_ad import RemoveAd
from src.infrastructure.http.ad_client import AdServiceAdSource
from src.infrastructure.messaging.aiokafka_consumer import AiokafkaMessageConsumer
from src.infrastructure.persistence.database import (
    create_engine,
    create_session_factory,
)
from src.infrastructure.persistence.uow import SQLAlchemyUnitOfWork
from src.metrics import metrics
from src.metrics_server import start_metrics_server
from src.presentation.kafka.ad_events_consumer import AdEventsConsumer
from src.settings import Settings
from src.tracing import configure_logging


def install_shutdown_handlers(stop: asyncio.Event) -> None:
    """Останавливает консьюмер по SIGTERM/SIGINT (spot eviction, деплой)."""
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(signum, stop.set)
        except NotImplementedError:
            # Windows не поддерживает add_signal_handler.
            signal.signal(
                signum,
                lambda *_: loop.call_soon_threadsafe(stop.set),
            )


async def main() -> None:
    configure_logging()
    settings = Settings()
    start_metrics_server(
        metrics,
        settings.metrics_port,
        enabled=settings.metrics_enabled,
    )
    engine = create_engine(settings)
    session_factory = create_session_factory(engine)

    consumer = AiokafkaMessageConsumer(
        AIOKafkaConsumer(
            settings.kafka_topic_ads,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
    )
    await consumer.start()

    stop = asyncio.Event()
    install_shutdown_handlers(stop)

    async with httpx.AsyncClient(timeout=5.0) as client:
        ad_source = AdServiceAdSource(client, settings.ad_service_url)
        uow = SQLAlchemyUnitOfWork(session_factory)
        events_consumer = AdEventsConsumer(
            consumer=consumer,
            handle_ad_event=HandleAdEvent(
                index_ad=IndexAd(uow, ad_source),
                remove_ad=RemoveAd(uow),
            ),
            max_attempts=settings.kafka_consumer_max_attempts,
            retry_backoff=settings.kafka_consumer_retry_backoff,
        )
        try:
            await events_consumer.run(stop)
        finally:
            await consumer.stop()
            await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())

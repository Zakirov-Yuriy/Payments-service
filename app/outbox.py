"""Outbox relay: фоновый публикатор событий из таблицы outbox в RabbitMQ.

Гарантия at-least-once: событие пишется в таблицу outbox в одной транзакции
с платежом. Relay периодически выбирает неопубликованные события
(FOR UPDATE SKIP LOCKED — безопасно при нескольких репликах), публикует их
в RabbitMQ и только после успешной публикации помечает как published.
"""
import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import select, update

from app.broker import ROUTING_KEY, broker, payments_exchange
from app.config import settings
from app.database import async_session_factory
from app.models import OutboxEvent, OutboxStatus

logger = logging.getLogger("outbox")

_BATCH_SIZE = 50


async def _publish_batch() -> int:
    """Публикует одну пачку неопубликованных событий. Возвращает их количество."""
    async with async_session_factory() as session:
        async with session.begin():
            result = await session.execute(
                select(OutboxEvent)
                .where(OutboxEvent.status == OutboxStatus.pending)
                .order_by(OutboxEvent.created_at)
                .limit(_BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
            events = result.scalars().all()
            if not events:
                return 0

            published_ids = []
            for event in events:
                try:
                    await broker.publish(
                        event.payload,
                        routing_key=event.topic or ROUTING_KEY,
                        exchange=payments_exchange,
                    )
                    published_ids.append(event.id)
                except Exception:  # noqa: BLE001
                    # Не смогли опубликовать — оставляем pending, повторим позже.
                    logger.exception("Failed to publish outbox event %s", event.id)

            if published_ids:
                await session.execute(
                    update(OutboxEvent)
                    .where(OutboxEvent.id.in_(published_ids))
                    .values(
                        status=OutboxStatus.published,
                        published_at=datetime.now(timezone.utc),
                    )
                )
            return len(published_ids)


async def run_outbox_relay(stop_event: asyncio.Event) -> None:
    """Бесконечный цикл публикации, пока не установлен stop_event."""
    logger.info("Outbox relay started (poll interval=%.1fs)", settings.outbox_poll_interval)
    while not stop_event.is_set():
        try:
            published = await _publish_batch()
            if published:
                logger.info("Published %d outbox event(s)", published)
        except Exception:  # noqa: BLE001
            logger.exception("Outbox relay iteration failed")
        try:
            await asyncio.wait_for(
                stop_event.wait(), timeout=settings.outbox_poll_interval
            )
        except asyncio.TimeoutError:
            pass
    logger.info("Outbox relay stopped")

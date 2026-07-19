"""Тесты outbox relay: публикация событий и пометка published."""
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import func, select

from app import broker as broker_mod
from app import outbox as outbox_mod
from app.config import settings
from app.database import async_session_factory
from app.models import OutboxEvent, OutboxStatus

HEADERS = {"X-API-Key": settings.api_key}


async def _pending_count() -> int:
    async with async_session_factory() as s:
        return await s.scalar(
            select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.status == OutboxStatus.pending
            )
        )


async def test_creating_payment_writes_outbox_event(client):
    await client.post(
        "/api/v1/payments",
        json={"amount": "10", "currency": "RUB"},
        headers={**HEADERS, "Idempotency-Key": "ob-1"},
    )
    async with async_session_factory() as s:
        event = await s.scalar(select(OutboxEvent))
    assert event is not None
    assert event.topic == "payments.new"
    assert "payment_id" in event.payload
    assert event.status == OutboxStatus.pending


async def test_relay_publishes_and_marks_published(client, monkeypatch):
    await client.post(
        "/api/v1/payments",
        json={"amount": "10", "currency": "RUB"},
        headers={**HEADERS, "Idempotency-Key": "ob-2"},
    )
    assert await _pending_count() == 1

    publish = AsyncMock()
    monkeypatch.setattr(broker_mod.broker, "publish", publish)

    n = await outbox_mod._publish_batch()

    assert n == 1
    publish.assert_awaited_once()
    # Публикуем в основной обменник с правильным routing key.
    assert publish.await_args.kwargs["exchange"] is broker_mod.payments_exchange
    assert publish.await_args.kwargs["routing_key"] == "payments.new"
    # Событие помечено published — повторно не отправится.
    assert await _pending_count() == 0

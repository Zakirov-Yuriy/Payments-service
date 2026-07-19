"""Тесты consumer'а: обработка, статусы, идемпотентность, retry и DLQ."""
from unittest.mock import AsyncMock

import pytest

from app import broker as broker_mod
from app import consumer as consumer_mod
from app.database import async_session_factory
from app.models import Payment, PaymentStatus
from app.schemas import PaymentEvent
from app.webhook import WebhookDeliveryError


def _msg(headers=None):
    return type("Msg", (), {"headers": headers or {}})()


async def _status(payment_id) -> PaymentStatus:
    async with async_session_factory() as s:
        p = await s.get(Payment, payment_id)
        return p.status


async def test_success_sets_succeeded_and_sends_webhook(make_payment, monkeypatch):
    pid = await make_payment(webhook_url="http://hook")
    monkeypatch.setattr(consumer_mod, "_emulate_processing", AsyncMock(return_value=True))
    sent = AsyncMock()
    monkeypatch.setattr(consumer_mod, "send_webhook", sent)

    await consumer_mod.process_payment(PaymentEvent(payment_id=pid), _msg())

    assert await _status(pid) == PaymentStatus.succeeded
    sent.assert_awaited_once()


async def test_failed_outcome_is_terminal_not_dlq(make_payment, monkeypatch):
    pid = await make_payment(webhook_url=None)
    monkeypatch.setattr(consumer_mod, "_emulate_processing", AsyncMock(return_value=False))
    publish = AsyncMock()
    monkeypatch.setattr(broker_mod.broker, "publish", publish)

    await consumer_mod.process_payment(PaymentEvent(payment_id=pid), _msg())

    assert await _status(pid) == PaymentStatus.failed
    publish.assert_not_awaited()  # бизнес-ошибка платежа не идёт в DLQ


async def test_webhook_failure_first_attempt_goes_to_retry(make_payment, monkeypatch):
    pid = await make_payment(webhook_url="http://unreachable")
    monkeypatch.setattr(consumer_mod, "_emulate_processing", AsyncMock(return_value=True))
    monkeypatch.setattr(
        consumer_mod, "send_webhook", AsyncMock(side_effect=WebhookDeliveryError("boom"))
    )
    publish = AsyncMock()
    monkeypatch.setattr(broker_mod.broker, "publish", publish)

    await consumer_mod.process_payment(PaymentEvent(payment_id=pid), _msg({"x-attempt": 1}))

    publish.assert_awaited_once()
    kwargs = publish.await_args.kwargs
    assert kwargs["exchange"] is broker_mod.retry_exchange
    assert kwargs["headers"]["x-attempt"] == 2
    assert "expiration" in kwargs  # задержка backoff


async def test_webhook_failure_last_attempt_goes_to_dlq(make_payment, monkeypatch):
    pid = await make_payment(webhook_url="http://unreachable")
    monkeypatch.setattr(consumer_mod, "_emulate_processing", AsyncMock(return_value=True))
    monkeypatch.setattr(
        consumer_mod, "send_webhook", AsyncMock(side_effect=WebhookDeliveryError("boom"))
    )
    publish = AsyncMock()
    monkeypatch.setattr(broker_mod.broker, "publish", publish)

    # attempt == max_processing_attempts (3) -> DLQ
    await consumer_mod.process_payment(PaymentEvent(payment_id=pid), _msg({"x-attempt": 3}))

    publish.assert_awaited_once()
    assert publish.await_args.kwargs["exchange"] is broker_mod.dlx_exchange


async def test_terminal_payment_not_reprocessed(make_payment, monkeypatch):
    # Повторная доставка сообщения для уже обработанного платежа не эмулирует заново.
    pid = await make_payment(status=PaymentStatus.succeeded, webhook_url="http://hook")
    emulate = AsyncMock(return_value=True)
    monkeypatch.setattr(consumer_mod, "_emulate_processing", emulate)
    monkeypatch.setattr(consumer_mod, "send_webhook", AsyncMock())

    await consumer_mod.process_payment(PaymentEvent(payment_id=pid), _msg())

    emulate.assert_not_awaited()

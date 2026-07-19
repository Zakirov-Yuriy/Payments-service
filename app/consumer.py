"""Consumer (сервис `consumer`): единственный обработчик, делающий всё.

Для каждого сообщения из очереди payments.new:
  1. загружает платёж;
  2. идемпотентно эмулирует обработку (2-5 сек, 90% success / 10% failed);
  3. обновляет статус в БД;
  4. отправляет webhook (3 попытки, экспоненциальный backoff);
  5. при неустранимой ошибке — повторная попытка обработки сообщения
     (экспоненциальная задержка через retry-очередь) либо отправка в DLQ
     после MAX_PROCESSING_ATTEMPTS попыток.
"""
import asyncio
import logging
import random
import uuid
from datetime import datetime, timezone

from faststream import FastStream
from faststream.rabbit import RabbitMessage

from app.broker import (
    ROUTING_KEY,
    broker,
    dlx_exchange,
    new_queue,
    payments_exchange,
    retry_exchange,
    setup_topology,
)
from app.config import settings
from app.database import async_session_factory
from app.models import Payment, PaymentStatus
from app.schemas import PaymentEvent, WebhookPayload
from app.webhook import WebhookDeliveryError, send_webhook

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("consumer")

app = FastStream(broker)


@app.on_startup
async def on_startup() -> None:
    await setup_topology()
    logger.info("Consumer started")


async def _emulate_processing() -> bool:
    """Эмуляция обращения к платёжному шлюзу: 2-5 сек, 90% успех."""
    await asyncio.sleep(random.uniform(2.0, 5.0))
    return random.random() < 0.90


async def _load_payment(payment_id: uuid.UUID) -> Payment | None:
    async with async_session_factory() as session:
        return await session.get(Payment, payment_id)


async def _set_status(payment_id: uuid.UUID, status: PaymentStatus) -> Payment:
    async with async_session_factory() as session:
        async with session.begin():
            payment = await session.get(Payment, payment_id, with_for_update=True)
            payment.status = status
            payment.processed_at = datetime.now(timezone.utc)
        await session.refresh(payment)
        return payment


async def _retry_or_dead_letter(
    event: PaymentEvent, attempt: int, reason: str
) -> None:
    """Планирует повторную попытку или отправляет сообщение в DLQ."""
    body = event.model_dump(mode="json")

    if attempt >= settings.max_processing_attempts:
        await broker.publish(
            body,
            routing_key=ROUTING_KEY,
            exchange=dlx_exchange,
            headers={"x-attempt": attempt, "x-error": reason[:255]},
        )
        logger.error(
            "Payment %s sent to DLQ after %d attempts: %s",
            event.payment_id, attempt, reason,
        )
        return

    delay = settings.retry_base_delay * (2 ** (attempt - 1))
    await broker.publish(
        body,
        routing_key=ROUTING_KEY,
        exchange=retry_exchange,
        headers={"x-attempt": attempt + 1},
        expiration=delay,  # per-message TTL (сек) для retry-очереди
    )
    logger.warning(
        "Payment %s scheduled for retry #%d in %.1fs: %s",
        event.payment_id, attempt + 1, delay, reason,
    )


@broker.subscriber(new_queue, payments_exchange)
async def process_payment(event: PaymentEvent, msg: RabbitMessage) -> None:
    attempt = int(msg.headers.get("x-attempt", 1))
    payment_id = event.payment_id

    payment = await _load_payment(payment_id)
    if payment is None:
        # Событие обогнало коммит платежа (маловероятно при outbox) — повторим.
        await _retry_or_dead_letter(event, attempt, "payment not found")
        return

    try:
        # Идемпотентность обработки: эмулируем только для pending-платежей.
        if payment.status == PaymentStatus.pending:
            succeeded = await _emulate_processing()
            new_status = (
                PaymentStatus.succeeded if succeeded else PaymentStatus.failed
            )
            payment = await _set_status(payment_id, new_status)
            logger.info("Payment %s processed -> %s", payment_id, new_status.value)

        # Доставка webhook (идемпотентна: можно повторять для того же платежа).
        if payment.webhook_url:
            await send_webhook(
                payment.webhook_url,
                WebhookPayload(
                    payment_id=payment.id,
                    status=payment.status,
                    amount=payment.amount,
                    currency=payment.currency,
                    processed_at=payment.processed_at,
                ),
            )
    except WebhookDeliveryError as exc:
        await _retry_or_dead_letter(event, attempt, str(exc))
    except Exception as exc:  # noqa: BLE001 — любой инфраструктурный сбой
        logger.exception("Unexpected error processing payment %s", payment_id)
        await _retry_or_dead_letter(event, attempt, repr(exc))

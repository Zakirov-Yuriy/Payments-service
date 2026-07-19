"""FastStream RabbitMQ: единый брокер и топология очередей/обменников.

Топология (реализует retry с экспоненциальной задержкой + DLQ):

    payments (direct exchange)
        └── payments.new      — основная рабочая очередь consumer'а

    payments.retry (direct exchange)
        └── payments.retry    — очередь ожидания. Сообщение кладётся сюда с
                                per-message TTL (expiration) = экспоненциальная
                                задержка. По истечении TTL сообщение
                                dead-letter'ится обратно в exchange `payments`,
                                т.е. возвращается в payments.new на повторную
                                обработку.

    payments.dlx (direct exchange)
        └── payments.dlq      — Dead Letter Queue: сюда попадают сообщения,
                                не обработанные за MAX_PROCESSING_ATTEMPTS попыток.

Счётчик попыток передаётся в заголовке сообщения `x-attempt`.
"""
import asyncio
import logging

import aio_pika
from faststream.rabbit import (
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)

from app.config import settings

logger = logging.getLogger("broker")

# ---- Имена ----
EXCHANGE_MAIN = "payments"
EXCHANGE_RETRY = "payments.retry"
EXCHANGE_DLX = "payments.dlx"

QUEUE_NEW = "payments.new"
QUEUE_RETRY = "payments.retry"
QUEUE_DLQ = "payments.dlq"

ROUTING_KEY = "payments.new"

# ---- Объекты FastStream (используются в publish / subscriber) ----
payments_exchange = RabbitExchange(EXCHANGE_MAIN, type=ExchangeType.DIRECT, durable=True)
retry_exchange = RabbitExchange(EXCHANGE_RETRY, type=ExchangeType.DIRECT, durable=True)
dlx_exchange = RabbitExchange(EXCHANGE_DLX, type=ExchangeType.DIRECT, durable=True)

new_queue = RabbitQueue(QUEUE_NEW, durable=True, routing_key=ROUTING_KEY)

# Единый брокер, общий для api (publisher) и consumer.
broker = RabbitBroker(settings.rabbitmq_url)


async def _retry(factory, *, what: str, attempts: int = 30, delay: float = 2.0):
    """Повторяет попытку установить соединение, пока RabbitMQ не поднимется.

    Нужно на старте: healthcheck может отдать 'healthy' раньше, чем AMQP-порт
    начнёт принимать соединения. Первичный connect_robust иначе падает fail-fast.
    """
    last_error: Exception | None = None
    for i in range(1, attempts + 1):
        try:
            return await factory()
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            logger.warning(
                "Waiting for %s to become available (attempt %d/%d): %s",
                what, i, attempts, exc,
            )
            await asyncio.sleep(delay)
    raise RuntimeError(f"{what} is not available after {attempts} attempts") from last_error


async def connect_broker() -> None:
    """Подключает брокер-публикатор с ожиданием готовности RabbitMQ."""
    await _retry(broker.connect, what="RabbitMQ broker")


async def setup_topology() -> None:
    """Идемпотентно создаёт обменники, очереди и привязки.

    Выполняется на старте и api, и consumer через отдельное aio-pika
    соединение — так топология гарантированно существует до первой публикации,
    независимо от того, какой сервис поднялся первым.
    """
    connection = await _retry(
        lambda: aio_pika.connect_robust(settings.rabbitmq_url), what="RabbitMQ"
    )
    try:
        channel = await connection.channel()

        main = await channel.declare_exchange(
            EXCHANGE_MAIN, aio_pika.ExchangeType.DIRECT, durable=True
        )
        retry = await channel.declare_exchange(
            EXCHANGE_RETRY, aio_pika.ExchangeType.DIRECT, durable=True
        )
        dlx = await channel.declare_exchange(
            EXCHANGE_DLX, aio_pika.ExchangeType.DIRECT, durable=True
        )

        q_new = await channel.declare_queue(QUEUE_NEW, durable=True)
        await q_new.bind(main, routing_key=ROUTING_KEY)

        q_retry = await channel.declare_queue(
            QUEUE_RETRY,
            durable=True,
            arguments={
                # По истечении TTL сообщение уходит обратно в основной обменник.
                "x-dead-letter-exchange": EXCHANGE_MAIN,
                "x-dead-letter-routing-key": ROUTING_KEY,
            },
        )
        await q_retry.bind(retry, routing_key=ROUTING_KEY)

        q_dlq = await channel.declare_queue(QUEUE_DLQ, durable=True)
        await q_dlq.bind(dlx, routing_key=ROUTING_KEY)
    finally:
        await connection.close()

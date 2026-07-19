"""FastAPI-приложение (сервис `api`).

Отвечает за:
  - приём запросов на создание/получение платежа;
  - запись платежа и события в outbox (транзакционно);
  - публикацию событий из outbox в RabbitMQ (фоновый relay).
"""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.payments import router as payments_router
from app.broker import broker, connect_broker, setup_topology
from app.outbox import run_outbox_relay

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. Топология RabbitMQ и подключение брокера-публикатора.
    #    setup_topology ждёт готовности RabbitMQ (retry), после чего
    #    подключение брокера гарантированно проходит.
    await setup_topology()
    await connect_broker()

    # 2. Фоновый outbox relay.
    stop_event = asyncio.Event()
    relay_task = asyncio.create_task(run_outbox_relay(stop_event))
    logger.info("API started")

    try:
        yield
    finally:
        stop_event.set()
        relay_task.cancel()
        try:
            await relay_task
        except asyncio.CancelledError:
            pass
        await broker.close()
        logger.info("API stopped")


app = FastAPI(title="Payments Processing Service", version="1.0.0", lifespan=lifespan)
app.include_router(payments_router)


@app.get("/health", tags=["health"])
async def health() -> dict:
    return {"status": "ok"}

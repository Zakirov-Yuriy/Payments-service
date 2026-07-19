"""Общие фикстуры pytest.

Тесты работают против реального PostgreSQL (JSONB/UUID/ENUM — специфика PG).
Схема создаётся из моделей и очищается перед каждым тестом, поэтому запускать
alembic заранее не нужно. Параметры БД берутся из окружения (см. .env.example);
по умолчанию — localhost:5432, как в docker-compose.
"""
import uuid

import httpx
import pytest
import pytest_asyncio
from httpx import ASGITransport
from sqlalchemy import text

from app.database import Base, async_session_factory, engine
from app.main import app
from app.models import Payment, PaymentStatus


@pytest_asyncio.fixture(autouse=True)
async def prepare_db():
    """Создаёт таблицы (идемпотентно) и очищает их перед каждым тестом.

    pytest-asyncio по умолчанию заводит отдельный event loop на каждый тест,
    а пул async-движка держит соединения, привязанные к loop'у. Поэтому в
    конце теста освобождаем движок — соединения открываются и закрываются в
    одном и том же loop'е.
    """
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(text("TRUNCATE payments, outbox"))
    yield
    await engine.dispose()


@pytest_asyncio.fixture
async def client():
    """HTTP-клиент к ASGI-приложению без внешних зависимостей (lifespan не
    запускается, брокер не подключается — эндпоинты создания/чтения его не
    требуют)."""
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest_asyncio.fixture
async def make_payment():
    """Фабрика: создаёт платёж в БД с нужным статусом."""

    async def _make(
        *,
        status: PaymentStatus = PaymentStatus.pending,
        webhook_url: str | None = None,
    ) -> uuid.UUID:
        async with async_session_factory() as session:
            async with session.begin():
                payment = Payment(
                    amount=100,
                    currency="RUB",
                    status=status,
                    idempotency_key=str(uuid.uuid4()),
                    webhook_url=webhook_url,
                    payment_metadata={},
                )
                session.add(payment)
            await session.refresh(payment)
            return payment.id

    return _make

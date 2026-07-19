"""Эндпоинты API v1: создание и получение платежа."""
import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_session
from app.models import OutboxEvent, OutboxStatus, Payment, PaymentStatus
from app.schemas import (
    PaymentCreateRequest,
    PaymentCreateResponse,
    PaymentResponse,
)
from app.security import require_api_key

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])

TOPIC_PAYMENTS_NEW = "payments.new"


@router.post(
    "",
    response_model=PaymentCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_api_key)],
)
async def create_payment(
    payload: PaymentCreateRequest,
    response: Response,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    session: AsyncSession = Depends(get_session),
) -> PaymentCreateResponse:
    """Создаёт платёж и в той же транзакции — событие в outbox.

    Идемпотентность: повторный запрос с тем же Idempotency-Key возвращает
    уже существующий платёж и не создаёт дубль.
    """
    # 1. Быстрая проверка идемпотентности.
    existing = await session.scalar(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    if existing is not None:
        response.headers["Idempotent-Replayed"] = "true"
        return PaymentCreateResponse(
            payment_id=existing.id,
            status=existing.status,
            created_at=existing.created_at,
        )

    # 2. Платёж + outbox-событие атомарно в одной транзакции (Outbox pattern).
    payment = Payment(
        amount=payload.amount,
        currency=payload.currency,
        description=payload.description,
        payment_metadata=payload.metadata,
        status=PaymentStatus.pending,
        idempotency_key=idempotency_key,
        webhook_url=payload.webhook_url,
    )
    session.add(payment)
    await session.flush()  # получаем payment.id

    session.add(
        OutboxEvent(
            topic=TOPIC_PAYMENTS_NEW,
            payload={"payment_id": str(payment.id)},
            status=OutboxStatus.pending,
        )
    )

    try:
        await session.commit()
    except Exception:
        await session.rollback()
        # Гонка: параллельный запрос с тем же ключом успел вставить платёж.
        existing = await session.scalar(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        if existing is not None:
            response.headers["Idempotent-Replayed"] = "true"
            return PaymentCreateResponse(
                payment_id=existing.id,
                status=existing.status,
                created_at=existing.created_at,
            )
        raise

    await session.refresh(payment)
    return PaymentCreateResponse(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


@router.get(
    "/{payment_id}",
    response_model=PaymentResponse,
    dependencies=[Depends(require_api_key)],
)
async def get_payment(
    payment_id: uuid.UUID,
    session: AsyncSession = Depends(get_session),
) -> Payment:
    payment = await session.get(Payment, payment_id)
    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found"
        )
    return payment

"""Pydantic-схемы запросов и ответов (Pydantic v2)."""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models import Currency, PaymentStatus


class PaymentCreateRequest(BaseModel):
    amount: Decimal = Field(..., gt=0, description="Сумма платежа, > 0")
    currency: Currency = Field(..., description="Валюта: RUB, USD или EUR")
    description: str | None = Field(None, max_length=512)
    metadata: dict = Field(default_factory=dict, description="Произвольные данные")
    webhook_url: str | None = Field(
        None, description="URL для уведомления о результате"
    )

    @field_validator("amount")
    @classmethod
    def _quantize(cls, v: Decimal) -> Decimal:
        # Нормализуем к двум знакам после запятой.
        return v.quantize(Decimal("0.01"))


class PaymentCreateResponse(BaseModel):
    """Ответ 202 Accepted при создании платежа."""

    model_config = ConfigDict(from_attributes=True)

    payment_id: uuid.UUID
    status: PaymentStatus
    created_at: datetime


class PaymentResponse(BaseModel):
    """Детальная информация о платеже."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    amount: Decimal
    currency: Currency
    description: str | None
    # Читаем из ORM-атрибута payment_metadata, но в JSON отдаём как "metadata".
    metadata: dict = Field(validation_alias="payment_metadata")
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str | None
    created_at: datetime
    processed_at: datetime | None


class PaymentEvent(BaseModel):
    """Тело события, публикуемого в очередь payments.new."""

    payment_id: uuid.UUID


class WebhookPayload(BaseModel):
    """Тело webhook-уведомления, отправляемого клиенту."""

    payment_id: uuid.UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    processed_at: datetime | None

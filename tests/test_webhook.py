"""Тесты доставки webhook: успех и экспоненциальный retry с исчерпанием попыток."""
import uuid
from decimal import Decimal

import pytest

from app import webhook as webhook_mod
from app.config import settings
from app.models import Currency, PaymentStatus
from app.schemas import WebhookPayload
from app.webhook import WebhookDeliveryError, send_webhook


def _payload():
    return WebhookPayload(
        payment_id=uuid.uuid4(),
        status=PaymentStatus.succeeded,
        amount=Decimal("10.00"),
        currency=Currency.RUB,
        processed_at=None,
    )


class _Resp:
    def __init__(self, code):
        self.status_code = code


class _FakeClient:
    """Подменяет httpx.AsyncClient. Считает количество POST-запросов."""

    calls = 0
    code = 200

    def __init__(self, *a, **k):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def post(self, url, json):
        type(self).calls += 1
        return _Resp(type(self).code)


@pytest.fixture(autouse=True)
def _fast_and_fake(monkeypatch):
    # Ускоряем backoff и фиксируем число попыток.
    monkeypatch.setattr(settings, "retry_base_delay", 0.01)
    monkeypatch.setattr(settings, "webhook_max_attempts", 3)
    _FakeClient.calls = 0
    monkeypatch.setattr(webhook_mod.httpx, "AsyncClient", _FakeClient)


async def test_webhook_success_single_attempt():
    _FakeClient.code = 200
    await send_webhook("http://hook", _payload())
    assert _FakeClient.calls == 1


async def test_webhook_retries_then_raises():
    _FakeClient.code = 500
    with pytest.raises(WebhookDeliveryError):
        await send_webhook("http://hook", _payload())
    # Ровно webhook_max_attempts попыток.
    assert _FakeClient.calls == 3

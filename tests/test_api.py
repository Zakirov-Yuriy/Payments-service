"""Тесты API: аутентификация, создание, идемпотентность, чтение, валидация."""
import uuid

import pytest

from app.config import settings

HEADERS = {"X-API-Key": settings.api_key}


def _body(**over):
    data = {
        "amount": "1234.56",
        "currency": "USD",
        "description": "test",
        "metadata": {"order": 42},
        "webhook_url": "http://example.com/hook",
    }
    data.update(over)
    return data


async def test_create_requires_api_key(client):
    r = await client.post(
        "/api/v1/payments",
        json=_body(),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert r.status_code == 401


async def test_create_returns_202_pending(client):
    r = await client.post(
        "/api/v1/payments",
        json=_body(),
        headers={**HEADERS, "Idempotency-Key": "k-1"},
    )
    assert r.status_code == 202
    data = r.json()
    assert data["status"] == "pending"
    assert uuid.UUID(data["payment_id"])
    assert "created_at" in data


async def test_idempotent_replay_returns_same_payment(client):
    first = await client.post(
        "/api/v1/payments", json=_body(), headers={**HEADERS, "Idempotency-Key": "k-2"}
    )
    second = await client.post(
        "/api/v1/payments", json=_body(), headers={**HEADERS, "Idempotency-Key": "k-2"}
    )
    assert first.status_code == second.status_code == 202
    assert first.json()["payment_id"] == second.json()["payment_id"]
    assert second.headers.get("Idempotent-Replayed") == "true"


async def test_missing_idempotency_key_is_422(client):
    r = await client.post("/api/v1/payments", json=_body(), headers=HEADERS)
    assert r.status_code == 422


async def test_amount_must_be_positive(client):
    r = await client.post(
        "/api/v1/payments",
        json=_body(amount="-5"),
        headers={**HEADERS, "Idempotency-Key": "k-3"},
    )
    assert r.status_code == 422


async def test_invalid_currency_is_422(client):
    r = await client.post(
        "/api/v1/payments",
        json=_body(currency="GBP"),
        headers={**HEADERS, "Idempotency-Key": "k-4"},
    )
    assert r.status_code == 422


async def test_get_payment_returns_details(client):
    created = await client.post(
        "/api/v1/payments", json=_body(), headers={**HEADERS, "Idempotency-Key": "k-5"}
    )
    pid = created.json()["payment_id"]
    r = await client.get(f"/api/v1/payments/{pid}", headers=HEADERS)
    assert r.status_code == 200
    data = r.json()
    assert data["id"] == pid
    assert data["amount"] == "1234.56"
    assert data["currency"] == "USD"
    # Поле отдаётся под ключом "metadata", хотя в модели зовётся payment_metadata.
    assert data["metadata"] == {"order": 42}


async def test_get_unknown_payment_is_404(client):
    r = await client.get(f"/api/v1/payments/{uuid.uuid4()}", headers=HEADERS)
    assert r.status_code == 404

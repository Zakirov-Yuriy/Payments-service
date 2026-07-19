"""Отправка webhook-уведомлений с экспоненциальным backoff."""
import asyncio
import logging

import httpx

from app.config import settings
from app.schemas import WebhookPayload

logger = logging.getLogger("webhook")


class WebhookDeliveryError(Exception):
    """Webhook не удалось доставить за все попытки."""


async def send_webhook(url: str, payload: WebhookPayload) -> None:
    """Пытается доставить webhook WEBHOOK_MAX_ATTEMPTS раз.

    Задержки экспоненциальные: base, base*2, base*4, ...
    Успех — код 2xx. Иначе бросает WebhookDeliveryError.
    """
    body = payload.model_dump(mode="json")
    last_error: Exception | None = None

    for attempt in range(1, settings.webhook_max_attempts + 1):
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(url, json=body)
            if 200 <= resp.status_code < 300:
                logger.info(
                    "Webhook delivered to %s for payment %s (attempt %d)",
                    url, payload.payment_id, attempt,
                )
                return
            last_error = RuntimeError(f"HTTP {resp.status_code}")
            logger.warning(
                "Webhook attempt %d for payment %s failed: HTTP %d",
                attempt, payload.payment_id, resp.status_code,
            )
        except httpx.HTTPError as exc:
            last_error = exc
            logger.warning(
                "Webhook attempt %d for payment %s failed: %s",
                attempt, payload.payment_id, exc,
            )

        # Не спим после последней попытки.
        if attempt < settings.webhook_max_attempts:
            delay = settings.retry_base_delay * (2 ** (attempt - 1))
            await asyncio.sleep(delay)

    raise WebhookDeliveryError(
        f"Webhook to {url} failed after {settings.webhook_max_attempts} attempts: "
        f"{last_error}"
    )

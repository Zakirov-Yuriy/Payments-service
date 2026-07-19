# Асинхронный сервис процессинга платежей

Микросервис асинхронной обработки платежей. Принимает запрос на оплату,
обрабатывает его через эмуляцию платёжного шлюза и уведомляет клиента о
результате через webhook.

Реализованы: **Outbox pattern**, **идемпотентность**, **retry с
экспоненциальной задержкой** и **Dead Letter Queue**.

# Стек

| Компонент | Технология |
|-----------|------------|
| API | FastAPI + Pydantic v2 |
| ORM | SQLAlchemy 2.0 (async) + asyncpg |
| Миграции | Alembic |
| Брокер | RabbitMQ + FastStream |
| Webhooks | httpx (async) |
| Инфраструктура | Docker + docker-compose |

# Архитектура

```
                    ┌──────────────────────────────────────────┐
   POST /payments   │  api (FastAPI)                            │
  ───────────────►  │  ┌────────────────────────────────────┐  │
                    │  │ 1 транзакция:                      │  │
                    │  │   INSERT payments (pending)        │  │
                    │  │   INSERT outbox (payments.new)     │  │
                    │  └────────────────────────────────────┘  │
                    │  Outbox relay (фоновая задача):           │
                    │    SELECT ... FOR UPDATE SKIP LOCKED      │
                    │    publish -> RabbitMQ, mark published    │
                    └───────────────────┬──────────────────────┘
                                        │  exchange "payments"
                                        ▼
                              ┌──────────────────┐
                              │ queue payments.new│
                              └────────┬─────────┘
                                       ▼
                    ┌──────────────────────────────────────────┐
                    │  consumer (FastStream)                    │
                    │   • эмуляция обработки (2–5с, 90/10)       │
                    │   • UPDATE payments.status                │
                    │   • webhook (3 попытки, exp backoff)      │
                    │   • ошибка? -> retry queue (exp TTL)      │
                    │     после 3 попыток -> DLQ                 │
                    └──────────────────────────────────────────┘
```

# Почему Outbox

Запись платежа в БД и публикация события в брокер — это две разные системы.
Если опубликовать событие напрямую в RabbitMQ внутри HTTP-обработчика, возможна
рассинхронизация: коммит в БД прошёл, а публикация упала (или наоборот).

Outbox решает это: платёж и событие пишутся **в одной транзакции БД**. Отдельный
relay-процесс затем надёжно доставляет события в брокер (at-least-once) и
помечает их опубликованными. Выборка идёт с `FOR UPDATE SKIP LOCKED`, поэтому
relay безопасно масштабируется на несколько реплик.

# Retry и Dead Letter Queue

Два независимых уровня повторов:

1. **Доставка webhook** — до `WEBHOOK_MAX_ATTEMPTS` попыток с экспоненциальной
   задержкой (`RETRY_BASE_DELAY * 2^n`) прямо в обработчике.
2. **Обработка сообщения** — если сообщение не удалось обработать (webhook
   исчерпал попытки или инфраструктурный сбой), оно уходит в очередь ожидания
   `payments.retry` с per-message TTL, равным экспоненциальной задержке. По
   истечении TTL сообщение возвращается в `payments.new` (dead-lettering).
   Номер попытки хранится в заголовке `x-attempt`. После
   `MAX_PROCESSING_ATTEMPTS` попыток сообщение отправляется в
   **`payments.dlq`**.

Важно: исход «10% ошибка» из эмуляции — это **бизнес-статус `failed`**
(нормальный терминальный результат платежа), по нему тоже отправляется webhook.
В DLQ попадают только сообщения с технической ошибкой обработки/доставки.

# Идемпотентность

- **API**: заголовок `Idempotency-Key` уникален (unique-индекс). Повторный
  запрос с тем же ключом возвращает уже созданный платёж без дубля
  (заголовок ответа `Idempotent-Replayed: true`).
- **Consumer**: эмуляция выполняется только для платежей в статусе `pending`,
  поэтому повторная доставка сообщения не приводит к повторной «оплате».

# Топология RabbitMQ

| Объект | Назначение |
|--------|------------|
| exchange `payments` (direct) | основной |
| queue `payments.new` | рабочая очередь consumer'а |
| exchange `payments.retry` (direct) | маршрутизация в очередь ожидания |
| queue `payments.retry` | ожидание с TTL, dead-letter обратно в `payments` |
| exchange `payments.dlx` (direct) | dead-letter |
| queue `payments.dlq` | окончательно упавшие сообщения |

# Схема данных

**payments**: `id`, `amount`, `currency`, `description`, `metadata` (JSONB),
`status`, `idempotency_key` (unique), `webhook_url`, `created_at`,
`processed_at`.

**outbox**: `id`, `topic`, `payload` (JSONB), `status`, `created_at`,
`published_at`.

# Запуск

```bash
cp .env.example .env          # при необходимости поправьте значения
docker compose up --build
```

Поднимутся 4 сервиса: `postgres`, `rabbitmq`, `api`, `consumer`.
Миграции применяются автоматически перед стартом `api`.

- API: <http://localhost:8000>
- Swagger UI: <http://localhost:8000/docs>
- RabbitMQ Management: <http://localhost:15672> (guest / guest)

# Примеры запросов

Во всех запросах требуется заголовок `X-API-Key` (значение — из `.env`,
по умолчанию `super-secret-api-key`).

# Создание платежа

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: super-secret-api-key" \
  -H "Idempotency-Key: 7d1c9d2e-0f1a-4b2c-9c3d-000000000001" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Пополнение счёта",
        "metadata": {"user_id": 42, "source": "mobile"},
        "webhook_url": "https://webhook.site/your-uuid"
      }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "b0e1...",
  "status": "pending",
  "created_at": "2026-07-19T08:00:00+00:00"
}
```

Повторный запрос с тем же `Idempotency-Key` вернёт тот же `payment_id` и
заголовок `Idempotent-Replayed: true`.

# Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: super-secret-api-key"
```

```json
{
  "id": "b0e1...",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Пополнение счёта",
  "metadata": {"user_id": 42, "source": "mobile"},
  "status": "succeeded",
  "idempotency_key": "7d1c9d2e-...",
  "webhook_url": "https://webhook.site/your-uuid",
  "created_at": "2026-07-19T08:00:00+00:00",
  "processed_at": "2026-07-19T08:00:04+00:00"
}
```

### Webhook

Через 2–5 секунд после создания consumer отправит `POST` на `webhook_url`:

```json
{
  "payment_id": "b0e1...",
  "status": "succeeded",
  "amount": "1500.00",
  "currency": "RUB",
  "processed_at": "2026-07-19T08:00:04+00:00"
}
```

Для проверки удобно указать URL с <https://webhook.site>.

# Переменные окружения

См. `.env.example`. Ключевые:

| Переменная | По умолчанию | Описание |
|------------|--------------|----------|
| `API_KEY` | `super-secret-api-key` | статический ключ для `X-API-Key` |
| `MAX_PROCESSING_ATTEMPTS` | `3` | попыток обработки сообщения до DLQ |
| `WEBHOOK_MAX_ATTEMPTS` | `3` | попыток доставки webhook |
| `RETRY_BASE_DELAY` | `1.0` | базовая задержка backoff (сек) |
| `OUTBOX_POLL_INTERVAL` | `1.0` | период опроса outbox relay (сек) |

# Структура проекта

```
payments-service/
├── app/
│   ├── config.py         # настройки (pydantic-settings)
│   ├── database.py       # async engine + сессии
│   ├── models.py         # ORM: Payment, OutboxEvent
│   ├── schemas.py        # Pydantic-схемы
│   ├── security.py       # аутентификация X-API-Key
│   ├── broker.py         # брокер FastStream + топология RabbitMQ
│   ├── outbox.py         # outbox relay-публикатор
│   ├── webhook.py        # доставка webhook с exp backoff
│   ├── main.py           # FastAPI-приложение (сервис api)
│   ├── consumer.py       # FastStream-приложение (сервис consumer)
│   └── api/payments.py   # эндпоинты
├── alembic/              # миграции
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── .env.example
```

# Тесты

Покрыты API (аутентификация, создание, идемпотентность, валидация, чтение),
доставка webhook (успех и исчерпание попыток), логика consumer'а (статусы,
идемпотентность обработки, ветвление retry/DLQ) и outbox relay.

Тестам нужен только PostgreSQL (схема создаётся из моделей автоматически).
Проще всего — поднять БД через compose и запустить pytest:

```bash
docker compose up -d postgres
pip install -r requirements-dev.txt
export POSTGRES_HOST=localhost POSTGRES_USER=payments POSTGRES_PASSWORD=payments POSTGRES_DB=payments API_KEY=super-secret-api-key
pytest
```


# Локальный запуск без Docker (опционально)

Нужны запущенные PostgreSQL и RabbitMQ. Затем:

```bash
pip install -r requirements.txt
export $(grep -v '^#' .env | xargs)   # или задайте переменные вручную
alembic upgrade head
uvicorn app.main:app --reload          # терминал 1: api
faststream run app.consumer:app        # терминал 2: consumer
```

# Inventory Event Service

Асинхронный микросервис приёмки и резервирования складских остатков на Go, построенный на базе событийно-ориентированной архитектуры (**Event-Driven Architecture**).

## Ключевые архитектурные решения
* **Transactional Outbox:** изменение остатков, создание заказа и запись события в таблицу `outbox_events` выполняются в рамках одной транзакции PostgreSQL, а фоновый воркер гарантированно публикует события в Kafka.
* **Идемпотентность (Idempotency):** повторная доставка сообщения из Kafka или повторный HTTP-запрос с тем же `event_id` безопасно пропускаются без повторного списания товара.
* **Защита от гонок (Concurrency Control):** блокировка строк остатков на уровне БД (`SELECT ... FOR UPDATE`) предотвращает уход остатков в минус при параллельных запросах.
* **Ручной коммит смещений Kafka (Manual Offset Commit):** `commit` выполняется только после успешной фиксации транзакции в PostgreSQL.
* **Наблюдаемость и надёжность:** структурированное JSON-логирование (`log/slog`), метрики `/metrics` для Prometheus и корректный `graceful shutdown` всех горутин через `errgroup`.

## Стек технологий
* **Язык:** Go 1.24 (`net/http`, `log/slog`, `errgroup`)
* **База данных:** PostgreSQL (`jackc/pgx/v5`, пул соединений `pgxpool`, SQL-миграции)
* **Брокер сообщений:** Kafka / Redpanda (`segmentio/kafka-go`)
* **Кэш и метрики:** Redis, Prometheus (`prometheus/client_golang`)
* **Инфраструктура и тесты:** Docker, Docker Compose, `testing` с детектором гонок (`-race`)

## Структура проекта
```text
+-- cmd/app/                 # Точка входа и graceful shutdown
+-- internal/
¦   +-- config/              # Конфигурация из переменных окружения
¦   +-- domain/              # Доменные модели и ошибки
¦   +-- metrics/             # Счётчики Prometheus
¦   +-- repository/postgres/ # Транзакции PostgreSQL, FOR UPDATE, Outbox
¦   +-- service/             # Бизнес-логика и unit-тесты
¦   +-- transport/
¦   ¦   +-- http/            # REST API эндпоинты
¦   ¦   L-- kafka/           # Kafka-консюмер с ручным коммитом offset
¦   L-- worker/              # Фоновый воркер публикации Outbox-событий
+-- migrations/              # SQL-миграции схемы БД
+-- Dockerfile
L-- docker-compose.yml
```

## Быстрый запуск

1. Поднять инфраструктуру:
   ```bash
   docker compose up -d
   ```
2. Применить миграцию:
   ```bash
   docker exec -i inventory-postgres psql -U app -d inventory < migrations/00001_init.sql
   ```
3. Запустить сервис и тесты:
   ```bash
   go test -v -race ./...
   go run ./cmd/app
   ```

## Примеры запросов

Резервирование остатков:
```bash
curl -X POST http://localhost:8080/api/v1/orders/reserve \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "11111111-1111-1111-1111-111111111111",
    "order_id": "22222222-2222-2222-2222-222222222222",
    "items": [{"sku": "SKU-1001", "qty": 3}]
  }'
```

Проверка метрик и здоровья сервиса:
* `GET /healthz` — статус работы сервиса
* `GET /metrics` — метрики Prometheus (`inventory_orders_reserved_total`, `inventory_duplicate_events_total`)
# Search Service

Read-side CQRS для маркетплейса. Слушает Kafka-топик `ads`, дёргает `GET /internal/ads/{id}` у Ad Service и поддерживает денормализованный индекс в PostgreSQL для полнотекстового поиска и автодополнения.

## Стек

- Python 3.13, FastAPI, SQLAlchemy (async), PostgreSQL
- PostgreSQL full-text search (`to_tsvector('russian', ...)` + GIN-индекс)
- Kafka (Redpanda локально) — aiokafka consumer
- httpx — клиент к Ad Service
- Alembic — миграции
- uv — управление зависимостями

## Быстрый старт

```bash
uv sync

# Переменные окружения
cp .env.example .env

# PostgreSQL
docker compose up -d

# Миграции
make migrate

# API
make run

# В соседнем терминале — консьюмер, который слушает Kafka
make consumer
```

API стартует на `http://localhost:8003`.

## Переменные окружения

| Переменная                | По умолчанию                                                      | Описание                           |
|---------------------------|-------------------------------------------------------------------|------------------------------------|
| `POSTGRES_HOST`           | `localhost`                                                       | Хост PostgreSQL                    |
| `POSTGRES_PORT`           | `5435`                                                            | Порт PostgreSQL                    |
| `POSTGRES_DATABASE_NAME`  | `search_db`                                                       | Имя БД                             |
| `POSTGRES_USERNAME`       | `postgres`                                                        | Пользователь PostgreSQL            |
| `POSTGRES_PASSWORD`       | `postgres`                                                        | Пароль PostgreSQL                  |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092`                                                  | Kafka-брокеры                      |
| `KAFKA_TOPIC_ADS`         | `ads`                                                             | Топик с событиями объявлений       |
| `KAFKA_CONSUMER_GROUP`    | `search-service`                                                  | consumer group                     |
| `KAFKA_CONSUMER_MAX_ATTEMPTS` | `3`                                                          | Попыток обработки события до остановки |
| `KAFKA_CONSUMER_RETRY_BACKOFF` | `0.5`                                                       | Базовая пауза между попытками, сек |
| `AD_SERVICE_URL`          | `http://localhost:8002`                                           | Базовый URL Ad Service (internal)  |
| `METRICS_ENABLED`         | `true`                                                            | Экспонирование метрик              |
| `METRICS_PORT`            | `9100`                                                            | Порт метрик consumer               |

Метрики обработки Kafka: `search_kafka_events_total{event,outcome}` и
`search_kafka_errors_total{stage}`. Consumer отдаёт их на `METRICS_PORT`,
API — на `GET /metrics`.

## API

### Публичные эндпоинты (`/search`)

| Метод | Путь              | Описание                              | Auth |
|-------|-------------------|---------------------------------------|------|
| `GET` | `/search`         | Полнотекстовый поиск по объявлениям   | Нет  |
| `GET` | `/search/suggest` | Автодополнение по первым символам     | Нет  |

## Kafka consumer

Топик `ads`, consumer group `search-service`. События тонкие, поэтому Search Service источником истины о контенте объявления не является — по `ad_id` он всегда идёт за актуальной копией в Ad Service.

| Событие      | Действие                                                                                    |
|--------------|---------------------------------------------------------------------------------------------|
| `ad.created` | `GET /internal/ads/{ad_id}` → upsert в `search_index`                                       |
| `ad.updated` | `GET /internal/ads/{ad_id}` → upsert (или удаление, если объявление archived)               |
| `ad.deleted` | Удаление записи из `search_index` по `ad_id`                                                |

Если событие пришло не по порядку — вызов `/internal/ads/{id}` всегда отдаёт финальное состояние (включая `archived`), поэтому индекс сойдётся к правильному состоянию на следующем событии.

### Гарантии доставки

Consumer работает в режиме at-least-once: offset коммитится явно, ровно для
обработанного сообщения (`offset + 1`). Упавшее сообщение не коммитится и не
пропускается: обработка повторяется до `KAFKA_CONSUMER_MAX_ATTEMPTS` раз с
экспоненциальной паузой от `KAFKA_CONSUMER_RETRY_BACKOFF`. Если попытки
исчерпаны, consumer останавливается — после рестарта сообщение будет прочитано
заново с последнего закоммиченного offset. Usecase-ы идемпотентны (`upsert` /
`delete`), поэтому повторная обработка безопасна.

Осознанно пропускаются только «ядовитые» сообщения, которые не станут валидными
при повторе: невалидный JSON, отсутствующий `payload.ad_id`, неизвестный тип
события. Они коммитятся, логируются и учитываются в метриках, чтобы не
блокировать партицию.

Парсинг сырых Kafka-сообщений и цикл коммитов находятся в `src/presentation/kafka/`,
адаптер aiokafka — в `src/infrastructure/messaging/`, application-слой работает
с типизированным `AdEvent`.

### Остановка и spot-инстансы

Consumer корректно обрабатывает `SIGTERM`/`SIGINT` (деплой, вытеснение spot-инстанса):
перестаёт читать новые сообщения, доводит текущее до конца и коммитит его. Если
текущее сообщение обработать не удалось, оно остаётся незакоммиченным и будет
прочитано новым инстансом — потери нет, возможна только повторная идемпотентная
обработка. Ретраи при полученном сигнале не запускаются, чтобы уложиться в grace
period.

`run.sh` после сигнала ждёт завершения процессов не дольше `GRACE_SECONDS`
(по умолчанию 25 с), затем добивает их `SIGKILL`. Значение должно быть меньше
`terminationGracePeriodSeconds` пода (в Kubernetes по умолчанию 30 с).

## Make-команды

| Команда                          | Описание                          |
|----------------------------------|-----------------------------------|
| `make run`                       | Запуск API                        |
| `make consumer`                  | Kafka-консьюмер                   |
| `make check`                     | Линтинг + форматирование (ruff)   |
| `make test`                      | Запуск тестов                     |
| `make migrate`                   | Применить миграции                |
| `make migrate-create name="..."` | Сгенерировать миграцию            |

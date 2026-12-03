# Job Platform

Распределённая платформа фоновых задач на Go. Приложение принимает задачу по HTTP, сохраняет её в PostgreSQL и быстро возвращает `202 Accepted`. Outbox relay публикует событие в Kafka, а Worker выполняет обработчик. Ошибки выполнения приводят к повторной постановке с exponential backoff; после исчерпания попыток задача попадает в постоянную таблицу Dead Letter Queue.

## Возможности

- HTTP API для создания задачи и получения её состояния.
- PostgreSQL как источник истины для состояния задач.
- Transactional Outbox: создание задачи и события публикации атомарно.
- Kafka для доставки событий нескольким экземплярам Worker.
- Redis для дополнительной отметки успешно обработанных задач (TTL).
- Retry с exponential backoff и jitter; задержанные события не публикуются раньше срока.
- Dead Letter Queue в PostgreSQL (`dead_letters`) для задач, исчерпавших число попыток.
- Защита от параллельного захвата записей Outbox через `FOR UPDATE SKIP LOCKED`.
- Graceful shutdown API/Worker.

## Архитектура

```text
Client
  | POST /jobs
  v
HTTP API ---- transaction ----> PostgreSQL: jobs + outbox
                                      |
                                      v
                                Outbox Relay
                                      |
                                      v
                                    Kafka
                                      |
                                      v
                                   Worker ----> Redis (idempotency marker)
                                      |
                         +------------+------------+
                         |                         |
                      success                   failure
                         |                         |
                    jobs=done             retry scheduled in outbox
                                                   |
                                         attempts exhausted
                                                   |
                                           dead_letters (DLQ)
```

PostgreSQL - источник истины. Kafka обеспечивает доставку как минимум один раз (at-least-once): если процесс упадёт после публикации в Kafka, но до фиксации `published_at`, сообщение может быть опубликовано повторно. Поэтому обработчики прикладных задач должны быть идемпотентными. Redis - вспомогательный ускоритель, а не замена транзакционному состоянию в PostgreSQL.

## Стек

- Go 1.27.3
- PostgreSQL 16
- Kafka 4.x
- Redis 7
- Docker Compose
- golang-migrate

## Быстрый запуск

1. Создайте локальный env-файл:

   ```bash
   cp .env.example .env
   ```

2. Задайте в `.env` надёжный `POSTGRES_PASSWORD`. Для запуска через Compose переменные `DATABASE_URL`, `REDIS_URL` и `KAFKA_BROKERS` в контейнерах формируются из compose-файла.

3. Запустите инфраструктуру, миграции, API и Worker:

   ```bash
   docker compose up --build -d
   docker compose ps
   ```

4. Создайте задачу:

   ```bash
   curl -i http://localhost:8080/jobs \\
     -H 'Content-Type: application/json' \\
     -d '{"type":"email.send","payload":{"to":"user@example.com","subject":"Hello","body":"Background job"}}'
   ```

   API вернёт `202 Accepted` и JSON с `id` задачи.

5. Проверьте состояние:

   ```bash
   curl http://localhost:8080/jobs/<JOB_ID>
   curl http://localhost:8080/healthz
   ```

Для тестирования retry используйте тип `email.flaky`: демонстрационный handler намеренно завершается ошибкой на первых двух вызовах, затем успешно. Задержка retry растёт экспоненциально, поэтому выполнение займёт некоторое время.

Остановка:

```bash
docker compose down
# Удалить также данные PostgreSQL/Kafka/Redis:
docker compose down -v
```

## HTTP API

### `POST /jobs`

Тело:

```json
{
  "type": "email.send",
  "payload": { "to": "user@example.com", "subject": "Hi", "body": "Hello" }
}
```

Ответ: `202 Accepted` с объектом задачи. `type` обязателен; `payload` по умолчанию `{}`.

### `GET /jobs/{id}`

Возвращает задачу по UUID. Возможные ответы: `200`, `400` (невалидный UUID), `404` (не найдена).

### `GET /healthz` и `GET /readyz`

`/healthz` - liveness endpoint процесса API. `/readyz` проверяет доступность PostgreSQL и используется как readiness probe в Kubernetes. Доступность Kafka проверяется фоновым Outbox relay по факту публикации; API может принимать задачи, пока Kafka временно недоступна.

## Статусы задач

| Статус | Значение |
|---|---|
| `pending` | Ожидает публикации/выполнения, включая отложенный retry |
| `running` | Выполняется Worker |
| `done` | Успешно завершена |
| `dead` | Попытки исчерпаны или тип обработчика неизвестен; запись сохранена в DLQ |

`attempts` увеличивается при неудачной попытке, а `max_attempts` задаёт лимит. Повторная доставка Kafka-сообщения сама по себе не должна считаться новой попыткой, если задача уже завершена.

## Миграции

Миграции запускаются сервисом `migrate` при `docker compose up`:

- `0001_init` - таблица задач.
- `0002_outbox` - transactional outbox.
- `0003_reliability` - scheduled retry и отложенная публикация.
- `0004_dead_letters` - постоянная DLQ.

## Тесты и локальная разработка

```bash
gofmt -w cmd internal
go test ./...
go test -race ./...
go vet ./...
```

Для локального запуска бинарников необходимы доступные PostgreSQL, Kafka и Redis; установите `DATABASE_URL`, `KAFKA_BROKERS`, `REDIS_URL`, затем примените миграции.

## Переменные окружения

| Переменная | Назначение |
|---|---|
| `DATABASE_URL` | DSN PostgreSQL |
| `KAFKA_BROKERS` | Список Kafka broker адресов (через запятую пока не поддерживается в конфигурации приложения; указывается один bootstrap адрес) |
| `REDIS_URL` | Redis URL, включая пароль/DB при необходимости |
| `POSTGRES_USER` | Пользователь PostgreSQL в Compose |
| `POSTGRES_PASSWORD` | Пароль PostgreSQL в Compose |
| `POSTGRES_DB` | Имя БД в Compose |
| `KAFKA_CLUSTER_ID` | Идентификатор Kafka KRaft cluster |

## Ограничения и дальнейшее развитие

- Redis idempotency marker записывается после успешного обновления PostgreSQL. Состояние PostgreSQL остаётся авторитетным; Redis недоступен - обработка не должна ломаться.
- Реальная отправка email сейчас демонстрационная (handler имитирует работу), подключите провайдера и transactional idempotency key для внешнего эффекта.
- `email.flaky` - тестовый handler, не предназначен для production.
- Для production следует добавить аутентификацию API, rate limiting, лимиты размера payload, TLS/SASL для Kafka, секреты вместо открытых env-паролей, retention/архивацию DLQ и алерты.
- Следующие этапы roadmap: **Шаг 4 - Observability** (Prometheus/Grafana, метрики latency/throughput/retry/DLQ и алерты); **Шаг 5 - Kubernetes** (Deployment, Service, ConfigMap/Secret, probes, HPA, PodDisruptionBudget).

## Шаг 4 - Observability

В проект добавлен Prometheus-совместимый `/metrics` endpoint:

- API: `http://localhost:8080/metrics`
- Worker: `http://localhost:9090/metrics`

Экспортируются счётчики HTTP-запросов, принятых задач, успешных обработок, retry и DLQ. Метрики не содержат идентификаторов задач и других высококардинальных labels.

При запуске через Compose также доступны:

- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (логин/пароль из `GRAFANA_USER` и `GRAFANA_PASSWORD` в `.env`)

Prometheus конфигурация находится в `monitoring/prometheus.yml`, dashboard - в `monitoring/grafana/dashboards/jobplatform.json`. Это базовые счётчики; histogram latency, Kafka consumer lag, PostgreSQL pool saturation и alert rules остаются следующими улучшениями перед production.

## Шаг 5 - Kubernetes

Манифесты находятся в `k8s/` и включают API/Worker Deployments и Services, ConfigMap/Secret, health probes, CPU-based HPA, PodDisruptionBudget и Prometheus/Grafana workloads.

Сборка и загрузка образа зависят от кластера (для локального kind/minikube образ нужно загрузить в кластер):

```bash
# Сначала примените миграции к целевой PostgreSQL:
migrate -path migrations -database "$DATABASE_URL" up
# Соберите и загрузите образ в кластер (пример для kind):
docker build -t jobplatform:latest .
kind load docker-image jobplatform:latest
# Установите PostgreSQL, Kafka и Redis в кластере либо укажите адреса внешних managed-сервисов.
# Исправьте DATABASE_URL / REDIS_URL и пароль Grafana в k8s/01-config.yaml и k8s/05-monitoring.yaml.
kubectl apply -f k8s/
```

Перед запуском API/Worker примените SQL миграции к PostgreSQL (тем же набором `migrations/*.sql`, что используется в Compose). PostgreSQL, Kafka и Redis намеренно не разворачиваются этими манифестами: в production предпочтительны управляемые сервисы или отдельные StatefulSet/операторы с persistent volumes, резервным копированием и настройками отказоустойчивости. Для HPA в кластере должен быть установлен Metrics Server.

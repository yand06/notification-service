# notification-service

Consumes `NotificationRequest` events from Kafka (`system-notifications`), fans them out over
WebSocket to the recipient user and sends them by mail. Failed events are retried, then published
to `system-notifications-dlt`; operators can inspect and replay the dead-letter topic.

## Stack

- Java 21
- Spring Boot 3.5.16
- Redis (tickets, dedup, WebSocket fan-out)
- Kafka (consumer and DLT producer)
- Mail (SMTP)
- Port 8084
- Package root `com.laawe.purchasing.notification`

## Endpoints

Base path `/api/v1/notification`:

| Method | Path | Access | Summary |
|---|---|---|---|
| GET | `/health` | public | Service status. |
| POST | `/tickets` | authenticated | Issue a single-use WebSocket ticket. Returns `ticket` and `expiresInSeconds`; response is `Cache-Control: no-store`. |
| GET | `/dlq?limit=20` | ADMIN or SUPERUSER | Inspect up to `limit` (1..100) oldest dead-letter records: partition, offset, key, timestamp, payload, parse status, `notificationIdf`, `kafka_dlt` exception message and original topic. |
| POST | `/dlq/replay?partition=&offset=` | ADMIN or SUPERUSER | Republish one dead-letter record to the main topic. |

WebSocket handshake: `/ws/notifications?ticket=<ticket>`. A `username` query parameter is not
consulted; missing, expired or reused tickets are rejected with HTTP 401.

## Delivery semantics

- Deduplication is **per channel** in Redis: `notification:dedup:<notificationIdf>:ws` and
  `notification:dedup:<notificationIdf>:mail`, both with the same TTL
  (`notification.dedup.ttl-seconds`, default 86400). A Redis failure fails the event (no
  fail-open): Kafka retries it or dead-letters it.
- Each channel is marked **before** its side effect. A channel already marked is skipped, so a
  retry never repeats a delivery that succeeded.
- WebSocket is at-most-once: its mark is never released, so a retry never repeats a fan-out
  that may have partially succeeded.
- WebSocket fan-out is cross-instance through Redis pub/sub (`notification:ws:broadcast` by
  default). The instance that consumes the Kafka event only publishes; every instance, the origin
  included, delivers to its own local sessions. One delivery path means a successful publish is
  never delivered twice. Redis pub/sub is fire-and-forget, so an instance that is down misses the
  message (still at-most-once).
- Redis is best effort for WebSocket: a publish failure (or no subscriber receiving the message)
  is logged and the origin instance delivers locally, so the Kafka event is never failed because
  of WebSocket. Mail and dedup keep their strict Redis behavior.
- The WS ticket lives in Redis, so the handshake and the fan-out both work when a user is
  connected to a different instance than the one that consumed the Kafka event.
- Mail is retried: if sending fails, the mail mark is released and the exception is rethrown so
  Kafka retries (5s backoff, 3 attempts) and finally dead-letters. Mail is marked and skipped
  when disabled (`MAIL_ENABLED=false`) or when the event has no recipient email.
- Null `notificationIdf` cannot be deduplicated; the DLQ replay endpoint refuses such records.

## Kafka consumption and DLT

- Listener: topic `system-notifications`, group `LAAWE_NOTIFICATION_CONSUMER_GROUP`,
  concurrency 3, per-record acknowledgment, auto offset reset `earliest`.
- Failures go through `DefaultErrorHandler` with `FixedBackOff(5000 ms, 3 attempts)`, then
  `DeadLetterPublishingRecoverer` publishes the record to `system-notifications-dlt` on the same
  partition. The DLT producer uses raw bytes, so a poisoned record keeps its original payload and
  can be replayed.
- Inspect and replay use a separate operator consumer group (`dlq-operator`), so reading the DLT
  never disturbs the main consumer group.
- Replay republishes key, value and every header except `kafka_dlt-*` to the main topic. It
  refuses a record that is not a valid `NotificationRequest`, or one without `notificationIdf`
  (dedup could not guard the replay).

## Configuration

| Variable | Required |
|---|---|
| `REDIS_HOST` | yes |
| `REDIS_PORT` | yes |
| `LAAWE_BOOTSTRAP_KFK_SERVER` | yes |
| `LAAWE_NOTIFICATION_CONSUMER_GROUP` | yes |
| `GATEWAY_SHARED_SECRET` | yes |
| `MAIL_HOST` | no (default `localhost`) |
| `MAIL_PORT` | no (default `1025`) |
| `MAIL_USERNAME` | no (default empty) |
| `MAIL_PASSWORD` | no (default empty) |
| `MAIL_ENABLED` | no (default `true`) |
| `MAIL_FROM` | no (default `no-reply@purchasing.local`) |
| `NOTIFICATION_DEDUP_TTL_SECONDS` | no (default `86400`) |
| `WEBSOCKET_TICKET_TTL_SECONDS` | no (default `60`) |
| `WEBSOCKET_BROADCAST_CHANNEL` | no (default `notification:ws:broadcast`) |
| `WEBSOCKET_INSTANCE_ID` | no (default empty) |
| `WEBSOCKET_MAX_MESSAGE_BYTES` | no (default `262144`) |
| `WEBSOCKET_REDIS_LISTENER_ENABLED` | no (default `true`) |
| `WEBSOCKET_ALLOWED_ORIGIN_PATTERNS` | no (default `http://localhost:3000,http://127.0.0.1:3000`) |
| `WEBSOCKET_ALLOW_ANY_ORIGIN` | no (default `false`) |
| `TRACING_PROBABILITY` | no (default `1.0`) |
| `ZIPKIN_ENDPOINT` | no (default `http://localhost:9411/api/v2/spans`) |
| `SWAGGER_ENABLED` | no (default `true`) |

## Run

```powershell
.\mvnw.cmd spring-boot:run
```

## Testing

```powershell
.\mvnw.cmd test
```

Tests use `src/test/resources/application-test.yaml`: Kafka listeners off, mail off, WebSocket
Redis listener off, Redis at `localhost:6379`, consumer group `test-group`, a test gateway
secret. No database is needed.

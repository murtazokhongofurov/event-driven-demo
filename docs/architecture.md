# Event-Driven Microservices Architecture

## System Overview

```
          +--------------+
          | OrderService |
          |   :8080      |
          +--------------+
                 |
                 | publishes events
                 v
          +----------------+
          |  Kafka Topic   |
          | orders.events  |
          +----------------+
             /          \
            /            \
           v              v
+------------------+   +----------------------+
| AnalyticsService |   | NotificationService  |
+------------------+   +----------------------+
        |                         |
        v                         v
   ClickHouse DB           Email/SMS (logs)
```

## Services

| Service | Port | Database | Role |
|---------|------|----------|------|
| OrderService | 8080 | PostgreSQL | REST API, produces events |
| AnalyticsService | — | ClickHouse | Consumes events, stores analytics |
| NotificationService | — | — | Consumes events, simulates notifications |

## Infrastructure

| Component | Port | Purpose |
|-----------|------|---------|
| Kafka | 9092 | Event streaming |
| Zookeeper | 2181 | Kafka coordination |
| PostgreSQL | 5432 | Order storage |
| ClickHouse | 9000/8123 | Analytics storage |
| Redis | 6379 | Idempotency/deduplication |

## Kafka Topics

- **orders.events** — 3 partitions, main event stream
- **orders.dlq** — 1 partition, dead letter queue

## Event Envelope

```json
{
  "event_id": "uuid",
  "event_type": "OrderCreated",
  "occurred_at": "2026-02-14T10:00:00Z",
  "schema_version": 1,
  "key": "order_id:123",
  "payload": {}
}
```

## Delivery Semantics

- **At-least-once**: Events may arrive multiple times
- **Idempotency**: Redis-based dedup with 24h TTL (`processed:{consumer}:{event_id}`)
- **Retry**: Exponential backoff (1s, 2s, 4s, 8s, 16s), max 5 retries
- **DLQ**: After exhausted retries → `orders.dlq`

## Event Types

### OrderCreated
Published on `POST /orders`. Payload: `order_id`, `user_id`, `total_amount`, `currency`.

### OrderStatusUpdated
Published on `PATCH /orders/{id}/status`. Payload: `order_id`, `old_status`, `new_status`, `version`.

## Notification Rules

| Event | Action |
|-------|--------|
| OrderCreated | Send email |
| OrderStatusUpdated → PAID | Send SMS + email |
| OrderStatusUpdated → SHIPPED | Send SMS |

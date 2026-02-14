# Demo Script

## Prerequisites

```bash
cd deploy
docker-compose up -d
```

Wait ~30s for all services to start and Kafka topics to be created.

Verify all containers are running:
```bash
docker-compose ps
```

---

## Step 1: Create Order

```bash
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": 10, "total_amount": 45000}' | jq
```

**Expected:**
- Order created with status `NEW`
- AnalyticsService logs: event processed
- NotificationService logs: `[EMAIL] user=10 order=1 status=CREATED`

Check logs:
```bash
docker-compose logs analytics-service --tail=5
docker-compose logs notification-service --tail=5
```

---

## Step 2: Update Order Status

```bash
curl -s -X PATCH http://localhost:8080/orders/1/status \
  -H "Content-Type: application/json" \
  -d '{"status": "PAID"}' | jq
```

**Expected:**
- OrderStatusUpdated event published
- AnalyticsService: new row in ClickHouse
- NotificationService: `[SMS]` + `[EMAIL]` for PAID status

---

## Step 3: Verify ClickHouse Data

```bash
docker-compose exec clickhouse clickhouse-client \
  --query "SELECT * FROM order_events FORMAT Pretty"
```

---

## Step 4: Failure Simulation (DLQ)

Restart notification-service with `FAIL_RATE=1.0`:

```bash
docker-compose stop notification-service
FAIL_RATE=1.0 docker-compose up -d notification-service
```

Create another order:
```bash
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": 20, "total_amount": 99000}' | jq
```

Watch retries and DLQ:
```bash
docker-compose logs notification-service --tail=30
```

**Expected:**
- 5 retry attempts with exponential backoff
- Event moved to `orders.dlq`

---

## Step 5: Duplicate Event Test

With `FAIL_RATE=0.0` (restore normal):
```bash
docker-compose stop notification-service
FAIL_RATE=0.0 docker-compose up -d notification-service
```

Re-publish the same order:
```bash
curl -s -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": 10, "total_amount": 45000}' | jq
```

Check logs — previously processed events should be skipped:
```bash
docker-compose logs notification-service --tail=10
docker-compose logs analytics-service --tail=10
```

---

## Step 6: Get Order

```bash
curl -s http://localhost:8080/orders/1 | jq
```

---

## Cleanup

```bash
docker-compose down -v
```

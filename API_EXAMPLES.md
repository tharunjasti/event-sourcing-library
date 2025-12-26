# API Examples

Quick reference for testing the Event Sourcing Library.

## Setup

Start the services:
```bash
docker-compose up
```

Base URL: `http://localhost:8080`

---

## Complete Order Flow

### 1. Create Order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "customer-123"
  }'
```

Response:
```json
{
  "orderId": "abc-123-def-456",
  "customerId": "customer-123",
  "status": "DRAFT",
  "version": 1
}
```

Save the `orderId` for next steps!

---

### 2. Add Items

```bash
# Add first item
curl -X POST http://localhost:8080/api/orders/{ORDER_ID}/items \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "laptop-15-inch",
    "quantity": 1,
    "price": 999.99
  }'

# Add second item
curl -X POST http://localhost:8080/api/orders/{ORDER_ID}/items \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "wireless-mouse",
    "quantity": 2,
    "price": 29.99
  }'

# Add third item
curl -X POST http://localhost:8080/api/orders/{ORDER_ID}/items \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "usb-c-cable",
    "quantity": 3,
    "price": 12.99
  }'
```

Response:
```json
{
  "orderId": "abc-123-def-456",
  "itemCount": 3,
  "total": 1098.94,
  "version": 4
}
```

---

### 3. Get Order (Query - Rebuilds from Events!)

```bash
curl http://localhost:8080/api/orders/{ORDER_ID}
```

Response:
```json
{
  "orderId": "abc-123-def-456",
  "customerId": "customer-123",
  "status": "DRAFT",
  "items": [
    {
      "productId": "laptop-15-inch",
      "quantity": 1,
      "price": 999.99
    },
    {
      "productId": "wireless-mouse",
      "quantity": 2,
      "price": 29.99
    },
    {
      "productId": "usb-c-cable",
      "quantity": 3,
      "price": 12.99
    }
  ],
  "total": 1098.94,
  "version": 4
}
```

**Note:** This query rebuilt the entire state from 4 events!

---

### 4. Ship Order

```bash
curl -X POST http://localhost:8080/api/orders/{ORDER_ID}/ship \
  -H "Content-Type: application/json" \
  -d '{
    "trackingNumber": "FEDEX-123456789"
  }'
```

Response:
```json
{
  "orderId": "abc-123-def-456",
  "status": "SHIPPED",
  "trackingNumber": "FEDEX-123456789",
  "version": 5
}
```

---

## Testing Business Rules

### Rule: Cannot add items to shipped order

```bash
curl -X POST http://localhost:8080/api/orders/{ORDER_ID}/items \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "keyboard",
    "quantity": 1,
    "price": 79.99
  }'
```

Response (409 Conflict):
```json
{
  "error": "Cannot add items to shipped order"
}
```

---

### Rule: Cannot ship empty order

```bash
# Create new order
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId": "customer-456"}'

# Try to ship immediately (no items added)
curl -X POST http://localhost:8080/api/orders/{NEW_ORDER_ID}/ship \
  -H "Content-Type: application/json" \
  -d '{"trackingNumber": "TRACK-999"}'
```

Response (409 Conflict):
```json
{
  "error": "Cannot ship empty order"
}
```

---

### Rule: Cannot cancel shipped order

```bash
curl -X POST http://localhost:8080/api/orders/{SHIPPED_ORDER_ID}/cancel \
  -H "Content-Type: application/json" \
  -d '{
    "reason": "Customer changed mind"
  }'
```

Response (409 Conflict):
```json
{
  "error": "Cannot cancel shipped order"
}
```

---

## Event Sourcing in Action

### See Event History (via Logs)

After creating and modifying an order, check application logs:

```
2024-12-26 10:15:23 - Applied OrderCreated: customerId=customer-123
2024-12-26 10:15:45 - Applied ItemAdded: productId=laptop-15-inch, total=999.99
2024-12-26 10:15:52 - Applied ItemAdded: productId=wireless-mouse, total=1059.97
2024-12-26 10:16:01 - Applied ItemAdded: productId=usb-c-cable, total=1098.94
2024-12-26 10:16:15 - Applied OrderShipped: tracking=FEDEX-123456789
```

Every state change is an event!

---

### Verify Event Replay

```bash
# Get order (triggers event replay)
curl http://localhost:8080/api/orders/{ORDER_ID}
```

Check logs:
```
Loaded aggregate abc-123-def-456 at version 5 (5 events replayed)
```

The order state was rebuilt from scratch by replaying all 5 events!

---

## Testing Scenarios

### Scenario 1: Happy Path

```bash
#!/bin/bash
ORDER_ID=$(curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"customer-789"}' | jq -r '.orderId')

echo "Created order: $ORDER_ID"

curl -X POST http://localhost:8080/api/orders/$ORDER_ID/items \
  -H "Content-Type: application/json" \
  -d '{"productId":"product-1","quantity":5,"price":19.99}'

curl -X POST http://localhost:8080/api/orders/$ORDER_ID/ship \
  -H "Content-Type: application/json" \
  -d '{"trackingNumber":"TRACK-555"}'

curl http://localhost:8080/api/orders/$ORDER_ID | jq .
```

---

### Scenario 2: Cancel Before Shipping

```bash
#!/bin/bash
ORDER_ID=$(curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"customer-999"}' | jq -r '.orderId')

curl -X POST http://localhost:8080/api/orders/$ORDER_ID/items \
  -H "Content-Type: application/json" \
  -d '{"productId":"product-2","quantity":1,"price":99.99}'

curl -X POST http://localhost:8080/api/orders/$ORDER_ID/cancel \
  -H "Content-Type: application/json" \
  -d '{"reason":"Found better price elsewhere"}'

curl http://localhost:8080/api/orders/$ORDER_ID | jq .
```

---

### Scenario 3: Large Order (Tests Snapshot)

```bash
#!/bin/bash
ORDER_ID=$(curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"bulk-buyer"}' | jq -r '.orderId')

# Add 150 items to trigger snapshot at 100 events
for i in {1..150}; do
  curl -s -X POST http://localhost:8080/api/orders/$ORDER_ID/items \
    -H "Content-Type: application/json" \
    -d "{\"productId\":\"product-$i\",\"quantity\":1,\"price\":9.99}" > /dev/null
  echo "Added item $i/150"
done

echo "Created snapshot at event 100!"

# Query should use snapshot
curl http://localhost:8080/api/orders/$ORDER_ID | jq '{itemCount: .items | length, total, version}'
```

Check logs for:
```
Created snapshot for aggregate ... at version 100
Loaded snapshot for ... at version 100
Loaded aggregate ... at version 151 (51 events replayed)
```

Only 51 events replayed instead of 151! 66% faster.

---

## Performance Testing

```bash
# Simple load test
ab -n 1000 -c 10 \
  -p order.json \
  -T application/json \
  http://localhost:8080/api/orders

# order.json content:
{"customerId": "load-test-customer"}
```

---

## Cleanup

```bash
# Stop services
docker-compose down

# Remove volumes (clears Kafka data)
docker-compose down -v
```

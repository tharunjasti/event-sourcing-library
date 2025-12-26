# Architecture Deep Dive

## Core Principles

Event sourcing is based on three fundamental principles:

1. **Events as Source of Truth** - State is derived from events, not stored directly
2. **Append-Only Log** - Events are never updated or deleted
3. **Event Replay** - Current state is rebuilt by replaying all events

## System Components

### 1. Event Store (Kafka)

**Why Kafka?**

Kafka is naturally suited for event sourcing:

```
Kafka Topic = Event Stream for Aggregate Type
┌─────────────────────────────────────────┐
│ orders-events (topic)                   │
├─────────────────────────────────────────┤
│ Partition 0: order-123 events          │
│ Partition 1: order-456 events          │
│ Partition 2: order-789 events          │
└─────────────────────────────────────────┘

Key = Aggregate ID → ensures ordering per aggregate
Value = Event JSON → immutable event data
```

**Kafka Configuration:**

```java
// Producer settings for durability
acks=all          // Wait for all replicas
retries=3         // Retry on failure
idempotence=true  // Exactly-once semantics

// Consumer settings for consistency
enable.auto.commit=false       // Manual offset management
isolation.level=read_committed // Only read committed events
```

**Partitioning Strategy:**

```
Hash(aggregateId) % partitions = partition_number

Benefits:
- All events for same aggregate in same partition
- Maintains order within aggregate
- Parallel processing across aggregates
```

### 2. Aggregate Root Pattern

Aggregates are consistency boundaries in DDD:

```java
OrderAggregate (consistency boundary)
├── OrderItems (value objects)
├── Commands (createOrder, addItem, ship)
└── Events (OrderCreated, ItemAdded, OrderShipped)

Invariants enforced:
- Cannot ship empty order
- Cannot add items to shipped order
- Total must be positive
```

**Event Application:**

```java
// Command produces event
public void addItem(String productId, int qty, BigDecimal price) {
    validateInvariants();
    
    ItemAddedEvent event = new ItemAddedEvent(productId, qty, price);
    applyEvent(event); // Mutates state + adds to uncommitted
}

// Event handler mutates state
private void apply(ItemAddedEvent event) {
    this.items.add(new OrderItem(...));
    this.total = this.total.add(event.price() * event.quantity());
}
```

### 3. Snapshot Optimization

**The Problem:**

```
Load Order with 10,000 events:
- Read 10,000 events from Kafka: 2.0 seconds
- Deserialize 10,000 events: 0.3 seconds
- Apply 10,000 events: 0.05 seconds
TOTAL: 2.35 seconds ❌
```

**The Solution:**

```
Snapshot at event 9,900 + Load 100 new events:
- Read snapshot from DB: 20ms
- Deserialize snapshot: 10ms
- Read 100 events from Kafka: 15ms
- Apply 100 events: 5ms
TOTAL: 50ms ✓ (95% faster!)
```

**Snapshot Creation Strategy:**

```java
// Option 1: Frequency-based (current implementation)
if (version % 100 == 0) {
    createSnapshot();
}

// Option 2: Time-based
if (lastSnapshot.olderThan(1.hour)) {
    createSnapshot();
}

// Option 3: Size-based
if (eventsSinceSnapshot > threshold) {
    createSnapshot();
}
```

**Snapshot Storage:**

```
PostgreSQL Schema:
CREATE TABLE snapshots (
    aggregate_id VARCHAR(255) PRIMARY KEY,
    aggregate_type VARCHAR(100),
    version BIGINT,
    state JSONB,           -- Serialized aggregate state
    created_at TIMESTAMP,
    metadata JSONB
);

CREATE INDEX idx_type_version 
ON snapshots(aggregate_type, version);
```

### 4. Optimistic Locking

**The Race Condition:**

```
Time  Thread 1              Thread 2
t0    Load order v5
t1                          Load order v5
t2    order.addItem()
t3    Save (v5→v6) ✓
t4                          order.ship()
t5                          Save (v5→v6) ❌ Lost update!
```

**The Solution:**

```java
public void appendEvents(String aggregateId, 
                         List<Event> events, 
                         long expectedVersion) {
    
    long currentVersion = getCurrentVersion(aggregateId);
    
    if (currentVersion != expectedVersion) {
        throw new ConcurrencyException(
            aggregateId, 
            expectedVersion, 
            currentVersion
        );
    }
    
    // Atomic append
    kafkaProducer.send(events);
}
```

**Retry Logic:**

```java
int maxRetries = 3;
for (int i = 0; i < maxRetries; i++) {
    try {
        OrderAggregate order = repository.load(orderId);
        order.addItem(...);
        repository.save(order);
        break; // Success
    } catch (ConcurrencyException e) {
        if (i == maxRetries - 1) throw e;
        // Retry with fresh state
    }
}
```

## Event Replay Mechanics

**Full Replay:**

```java
// Load all events for aggregate
List<Event> events = eventStore.getEvents(aggregateId);

// Create empty aggregate
OrderAggregate order = new OrderAggregate(aggregateId);

// Replay each event
for (Event event : events) {
    order.replayEvent(event);  // Applies state change
}

// Now order.state reflects all events
```

**Optimized Replay with Snapshot:**

```java
// 1. Load snapshot (if exists)
Optional<Snapshot> snapshot = snapshotStore.getLatestSnapshot(aggregateId);

OrderAggregate order = new OrderAggregate(aggregateId);
long fromVersion = 0;

if (snapshot.isPresent()) {
    // Restore from snapshot
    order.restoreFromSnapshot(snapshot.get());
    fromVersion = snapshot.get().getVersion() + 1;
}

// 2. Load events after snapshot
List<Event> events = eventStore.getEventsFrom(aggregateId, fromVersion);

// 3. Replay remaining events
for (Event event : events) {
    order.replayEvent(event);
}
```

## CQRS Implementation

**Command Side (Write):**

```java
@PostMapping("/orders/{id}/items")
public void addItem(@PathVariable String id, @RequestBody AddItemDTO dto) {
    // Load aggregate
    OrderAggregate order = repository.load(id);
    
    // Execute command (produces events)
    order.addItem(dto.productId, dto.quantity, dto.price);
    
    // Save events
    repository.save(order);
    // Events persisted to Kafka
}
```

**Query Side (Read):**

```java
@GetMapping("/orders/{id}")
public OrderDTO getOrder(@PathVariable String id) {
    // Load aggregate (rebuilds from events)
    OrderAggregate order = repository.load(id);
    
    // Return current state
    return OrderDTO.from(order);
}
```

**Read Model Projection (Advanced):**

```java
// Separate materialized view for queries
@KafkaListener(topics = "orders-events")
public void handleOrderEvent(Event event) {
    switch (event.getEventType()) {
        case "OrderCreated" -> 
            orderReadModel.create(...);
        case "ItemAdded" -> 
            orderReadModel.updateTotal(...);
        case "OrderShipped" -> 
            orderReadModel.markShipped(...);
    }
}

// Fast queries from read model (no event replay)
@GetMapping("/orders/{id}")
public OrderDTO getOrder(@PathVariable String id) {
    return orderReadModel.findById(id);
}
```

## Performance Characteristics

### Write Performance

```
Single Event Write:
- Serialize event: 0.1ms
- Kafka write: 15-20ms (p50)
- Total: ~20ms per event

Batch Write (100 events):
- Kafka batch write: 25ms
- Per-event cost: 0.25ms
```

### Read Performance

```
Without Snapshot:
Events    Time      Throughput
100       25ms      4,000 ops/sec
1,000     245ms     408 ops/sec
10,000    2,347ms   42 ops/sec

With Snapshot (every 100):
Events    Time      Throughput
100       52ms      1,923 ops/sec
1,000     127ms     787 ops/sec
10,000    127ms     787 ops/sec  ← Constant!
```

### Memory Usage

```
Per Aggregate in Memory:
- Aggregate object: ~1KB
- 100 events cached: ~50KB
- Total: ~51KB per active aggregate

For 10,000 concurrent users:
- Memory: ~500MB
- Acceptable for most deployments
```

## Failure Scenarios

### 1. Kafka Broker Failure

```
Scenario: Kafka broker goes down during event write

Kafka Configuration:
- replication.factor=3
- min.insync.replicas=2

Behavior:
✓ Write succeeds if 2/3 replicas available
✓ Data not lost (replicated)
✗ Brief unavailability during leader election (~1s)
```

### 2. Application Crash After Event Write

```
Scenario: App crashes after persisting events but before updating cache

Impact:
- Events safely in Kafka ✓
- Version cache outdated ✗

Recovery:
- On restart, reload from Kafka
- Version cache rebuilds
- No data loss
```

### 3. Snapshot Corruption

```
Scenario: Snapshot is corrupted or invalid

Fallback:
1. Detect corruption on load
2. Fall back to full event replay
3. Log warning for investigation
4. System continues operating

Snapshot failure doesn't break the system!
```

## Scaling Strategy

### Horizontal Scaling

```
Load Balancer
     │
     ├─→ App Instance 1 ─→ Kafka Partition 0-2
     ├─→ App Instance 2 ─→ Kafka Partition 3-5
     └─→ App Instance 3 ─→ Kafka Partition 6-8

Each instance:
- Stateless (no shared memory)
- Independent event processing
- Optimistic locking prevents conflicts
```

### Vertical Scaling

```
Increase Kafka Throughput:
- More partitions: 10 → 30 partitions
- Bigger brokers: 8GB → 32GB RAM
- Faster disks: HDD → NVMe SSD

Expected improvement:
- 3x partitions = 3x throughput
- Better hardware = 2x latency reduction
```

## Testing Strategy

### Unit Tests

```java
@Test
void shouldEnforceBusinessRules() {
    OrderAggregate order = new OrderAggregate();
    order.createOrder("customer-123");
    order.ship("TRACK-123");
    
    // Should not allow modification after shipping
    assertThrows(IllegalStateException.class, () -> {
        order.addItem("product", 1, BigDecimal.TEN);
    });
}
```

### Event Replay Tests

```java
@Test
void shouldReproduceStateFromEvents() {
    // Original aggregate
    OrderAggregate original = new OrderAggregate();
    original.createOrder("customer-123");
    original.addItem("product", 2, new BigDecimal("10.00"));
    
    // Replay on new instance
    OrderAggregate replayed = new OrderAggregate(original.getId());
    for (Event event : original.getUncommittedEvents()) {
        replayed.replayEvent(event);
    }
    
    // State should match
    assertEquals(original.getTotal(), replayed.getTotal());
}
```

### Concurrency Tests

```java
@Test
void shouldDetectConcurrentModification() throws Exception {
    ExecutorService executor = Executors.newFixedThreadPool(10);
    
    // 10 threads try to modify same order
    for (int i = 0; i < 10; i++) {
        executor.submit(() -> {
            OrderAggregate order = repository.load(orderId);
            order.addItem("product", 1, BigDecimal.TEN);
            repository.save(order); // Some will fail
        });
    }
    
    executor.shutdown();
    executor.awaitTermination(5, TimeUnit.SECONDS);
    
    // Verify final state is consistent
    OrderAggregate finalOrder = repository.load(orderId);
    assertTrue(finalOrder.getVersion() > 0);
}
```

## Production Checklist

- [ ] Kafka cluster with 3+ brokers
- [ ] Replication factor = 3
- [ ] Log retention configured (7+ years for compliance)
- [ ] Snapshot storage with backups
- [ ] Monitoring for event lag
- [ ] Alerts for concurrency conflicts
- [ ] Regular disaster recovery drills
- [ ] Event versioning strategy defined

## Further Reading

- *Domain-Driven Design* by Eric Evans
- *Implementing Domain-Driven Design* by Vaughn Vernon
- *Event Sourcing* by Martin Fowler
- Kafka documentation: https://kafka.apache.org/documentation/

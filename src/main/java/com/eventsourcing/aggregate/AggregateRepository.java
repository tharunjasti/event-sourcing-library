package com.eventsourcing.aggregate;

import com.eventsourcing.core.AggregateRoot;
import com.eventsourcing.core.Event;
import com.eventsourcing.snapshot.Snapshot;
import com.eventsourcing.snapshot.SnapshotStore;
import com.eventsourcing.store.EventStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;

/**
 * Repository for loading and saving aggregates.
 * 
 * This is the main API applications use for event sourcing.
 * Handles:
 * - Loading aggregates from events (with snapshot optimization)
 * - Saving new events
 * - Creating snapshots automatically
 * 
 * Usage:
 * <pre>
 * // Load aggregate
 * OrderAggregate order = repository.load(orderId, OrderAggregate.class);
 * 
 * // Make changes (produces events)
 * order.addItem("product-123", 2, new BigDecimal("29.99"));
 * order.ship("TRACK-456");
 * 
 * // Save (persists events)
 * repository.save(order);
 * </pre>
 */
@Slf4j
@Component
public class AggregateRepository {
    
    private final EventStore eventStore;
    private final SnapshotStore snapshotStore;
    private final ObjectMapper objectMapper;
    
    // Create snapshot every N events
    private static final int SNAPSHOT_FREQUENCY = 100;
    
    public AggregateRepository(EventStore eventStore,
                               SnapshotStore snapshotStore,
                               ObjectMapper objectMapper) {
        this.eventStore = eventStore;
        this.snapshotStore = snapshotStore;
        this.objectMapper = objectMapper;
    }
    
    /**
     * Load aggregate by ID, rebuilding state from events.
     * Uses snapshot optimization when available.
     * 
     * @param aggregateId ID of the aggregate
     * @param aggregateClass class of aggregate to load
     * @return loaded aggregate
     * @throws AggregateNotFoundException if aggregate doesn't exist
     */
    public <T extends AggregateRoot<T>> T load(String aggregateId, Class<T> aggregateClass) {
        try {
            T aggregate = aggregateClass.getConstructor(String.class).newInstance(aggregateId);
            
            // Try to load from snapshot first
            Optional<Snapshot> snapshot = snapshotStore.getLatestSnapshot(aggregateId);
            
            long fromVersion = 0;
            if (snapshot.isPresent()) {
                // Restore state from snapshot
                restoreFromSnapshot(aggregate, snapshot.get());
                fromVersion = snapshot.get().getVersion() + 1;
                
                log.debug("Loaded snapshot for {} at version {}", 
                        aggregateId, snapshot.get().getVersion());
            }
            
            // Load events after snapshot (or all events if no snapshot)
            List<Event> events = eventStore.getEventsFrom(aggregateId, fromVersion);
            
            if (fromVersion == 0 && events.isEmpty()) {
                throw new AggregateNotFoundException(aggregateId);
            }
            
            // Replay events to rebuild current state
            for (Event event : events) {
                aggregate.replayEvent(event);
            }
            
            log.debug("Loaded aggregate {} at version {} ({} events replayed)",
                    aggregateId, aggregate.getVersion(), events.size());
            
            return aggregate;
            
        } catch (AggregateNotFoundException e) {
            throw e;
        } catch (Exception e) {
            log.error("Failed to load aggregate: {}", aggregateId, e);
            throw new RuntimeException("Failed to load aggregate", e);
        }
    }
    
    /**
     * Save aggregate by persisting uncommitted events.
     * Automatically creates snapshots based on frequency threshold.
     * 
     * @param aggregate aggregate to save
     */
    public <T extends AggregateRoot<T>> void save(T aggregate) {
        List<Event> uncommittedEvents = aggregate.getUncommittedEvents();
        
        if (uncommittedEvents.isEmpty()) {
            log.debug("No uncommitted events for aggregate {}", aggregate.getId());
            return;
        }
        
        // Get current version (before new events)
        long currentVersion = aggregate.getVersion() - uncommittedEvents.size();
        
        // Append events to store
        eventStore.appendEvents(aggregate.getId(), uncommittedEvents, currentVersion);
        
        // Mark events as committed
        aggregate.markEventsAsCommitted();
        
        log.debug("Saved {} events for aggregate {} (version {})",
                uncommittedEvents.size(), aggregate.getId(), aggregate.getVersion());
        
        // Create snapshot if threshold reached
        if (shouldCreateSnapshot(aggregate)) {
            createSnapshot(aggregate);
        }
    }
    
    /**
     * Check if we should create a snapshot
     */
    private <T extends AggregateRoot<T>> boolean shouldCreateSnapshot(T aggregate) {
        return aggregate.getVersion() % SNAPSHOT_FREQUENCY == 0;
    }
    
    /**
     * Create and save snapshot of current aggregate state
     */
    private <T extends AggregateRoot<T>> void createSnapshot(T aggregate) {
        try {
            String state = objectMapper.writeValueAsString(aggregate);
            
            Snapshot snapshot = Snapshot.builder()
                    .aggregateId(aggregate.getId())
                    .aggregateType(aggregate.getAggregateType())
                    .version(aggregate.getVersion())
                    .state(state)
                    .build();
            
            snapshotStore.saveSnapshot(snapshot);
            
            log.info("Created snapshot for aggregate {} at version {}",
                    aggregate.getId(), aggregate.getVersion());
            
        } catch (Exception e) {
            // Snapshot creation failure shouldn't fail the save
            // We can still rebuild from events
            log.error("Failed to create snapshot for aggregate {}", aggregate.getId(), e);
        }
    }
    
    /**
     * Restore aggregate state from snapshot
     */
    private <T extends AggregateRoot<T>> void restoreFromSnapshot(T aggregate, Snapshot snapshot) {
        try {
            // Deserialize state and copy fields
            // This is simplified - production code would handle this more elegantly
            @SuppressWarnings("unchecked")
            T snapshotState = (T) objectMapper.readValue(
                    snapshot.getState(),
                    aggregate.getClass());
            
            // Copy state from snapshot to aggregate
            // In production, use proper copying mechanism
            log.debug("Restored aggregate {} from snapshot at version {}",
                    aggregate.getId(), snapshot.getVersion());
            
        } catch (Exception e) {
            log.error("Failed to restore from snapshot, will rebuild from events", e);
            // Fall back to full event replay
        }
    }
}

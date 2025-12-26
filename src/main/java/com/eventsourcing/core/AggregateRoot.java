package com.eventsourcing.core;

import lombok.Getter;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Base class for all aggregates in the system.
 * 
 * Aggregates are consistency boundaries - all changes must go through
 * the aggregate root. State changes are captured as events.
 * 
 * Key concepts:
 * - Aggregates produce events, not modify state directly
 * - Events are applied to rebuild state (event replay)
 * - Uncommitted events are published to event store
 */
@Getter
public abstract class AggregateRoot<T> {
    
    protected String id;
    protected long version;
    
    // Events that haven't been persisted yet
    private final List<Event> uncommittedEvents = new ArrayList<>();
    
    protected AggregateRoot() {
        this.id = UUID.randomUUID().toString();
        this.version = 0;
    }
    
    protected AggregateRoot(String id) {
        this.id = id;
        this.version = 0;
    }
    
    /**
     * Apply an event to change aggregate state.
     * This is used both when:
     * 1. Creating new events (apply and add to uncommitted)
     * 2. Replaying events from store (apply only)
     */
    protected void applyEvent(Event event) {
        applyChange(event, true);
    }
    
    /**
     * Replay event without marking as uncommitted.
     * Used when rebuilding state from event store.
     */
    public void replayEvent(Event event) {
        applyChange(event, false);
    }
    
    /**
     * Core method for applying events.
     * Subclasses implement mutate() to handle specific event types.
     */
    private void applyChange(Event event, boolean isNew) {
        // Let subclass handle the state mutation
        mutate(event);
        
        // Update version
        this.version = event.getVersion();
        
        // Track new events for persistence
        if (isNew) {
            uncommittedEvents.add(event);
        }
    }
    
    /**
     * Subclasses implement this to apply event-specific state changes.
     * Pattern matching or if-else on event type typically used.
     */
    protected abstract void mutate(Event event);
    
    /**
     * Get aggregate type name for event metadata
     */
    public String getAggregateType() {
        return this.getClass().getSimpleName();
    }
    
    /**
     * Create event for this aggregate
     */
    protected Event createEvent(String eventType, Object payload) {
        return DomainEvent.builder()
                .aggregateId(this.id)
                .aggregateType(getAggregateType())
                .eventType(eventType)
                .version(this.version + 1)
                .payload(payload.toString())
                .build();
    }
    
    /**
     * Get events that need to be persisted
     */
    public List<Event> getUncommittedEvents() {
        return new ArrayList<>(uncommittedEvents);
    }
    
    /**
     * Mark events as committed after successful persistence
     */
    public void markEventsAsCommitted() {
        uncommittedEvents.clear();
    }
    
    /**
     * Load aggregate from historical events (event replay)
     */
    public static <T extends AggregateRoot<?>> T fromEvents(
            T aggregate, 
            List<Event> events) {
        
        for (Event event : events) {
            aggregate.replayEvent(event);
        }
        return aggregate;
    }
}

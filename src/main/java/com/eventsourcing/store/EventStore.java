package com.eventsourcing.store;

import com.eventsourcing.core.Event;

import java.util.List;
import java.util.Optional;

/**
 * Event Store interface - abstraction over event persistence.
 * 
 * The event store is an append-only log of all events.
 * Key properties:
 * - Events are never updated or deleted
 * - Events are ordered by version within an aggregate
 * - Events can be replayed to rebuild state
 * 
 * Implementations can use:
 * - Kafka (high throughput, distributed)
 * - PostgreSQL (ACID, queryable)
 * - EventStoreDB (purpose-built)
 */
public interface EventStore {
    
    /**
     * Append events to the store.
     * 
     * @param aggregateId ID of the aggregate
     * @param events events to append
     * @param expectedVersion expected current version (for optimistic locking)
     * @throws ConcurrencyException if version mismatch detected
     */
    void appendEvents(String aggregateId, List<Event> events, long expectedVersion);
    
    /**
     * Get all events for an aggregate.
     * Events are returned in version order (oldest first).
     * 
     * @param aggregateId ID of the aggregate
     * @return list of events, empty if aggregate doesn't exist
     */
    List<Event> getEvents(String aggregateId);
    
    /**
     * Get events for an aggregate starting from a specific version.
     * Used for snapshot optimization - load snapshot, then events after it.
     * 
     * @param aggregateId ID of the aggregate
     * @param fromVersion starting version (inclusive)
     * @return list of events from the version onwards
     */
    List<Event> getEventsFrom(String aggregateId, long fromVersion);
    
    /**
     * Get current version of an aggregate.
     * 
     * @param aggregateId ID of the aggregate
     * @return current version, or empty if aggregate doesn't exist
     */
    Optional<Long> getCurrentVersion(String aggregateId);
    
    /**
     * Check if aggregate exists in the store.
     */
    boolean exists(String aggregateId);
    
    /**
     * Get all events of a specific type across all aggregates.
     * Useful for projections and event processing.
     * 
     * @param eventType type of event to retrieve
     * @return list of matching events
     */
    List<Event> getEventsByType(String eventType);
}

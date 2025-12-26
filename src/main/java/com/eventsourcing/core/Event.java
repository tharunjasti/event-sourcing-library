package com.eventsourcing.core;

import java.time.Instant;
import java.util.UUID;

/**
 * Base interface for all domain events.
 * Events are immutable facts that have occurred in the system.
 */
public interface Event {
    
    /**
     * Unique identifier for this event
     */
    UUID getEventId();
    
    /**
     * ID of the aggregate this event belongs to
     */
    String getAggregateId();
    
    /**
     * Type of aggregate (Order, Account, etc.)
     */
    String getAggregateType();
    
    /**
     * Event type (OrderCreated, OrderShipped, etc.)
     */
    String getEventType();
    
    /**
     * When this event occurred
     */
    Instant getTimestamp();
    
    /**
     * Version of the aggregate after this event
     * Used for optimistic locking
     */
    long getVersion();
    
    /**
     * Event payload as JSON
     */
    String getPayload();
    
    /**
     * Optional metadata (user ID, correlation ID, etc.)
     */
    String getMetadata();
}

package com.eventsourcing.core;

import lombok.Builder;
import lombok.Value;

import java.time.Instant;
import java.util.UUID;

/**
 * Concrete implementation of Event.
 * Immutable value object representing a domain event.
 */
@Value
@Builder
public class DomainEvent implements Event {
    
    @Builder.Default
    UUID eventId = UUID.randomUUID();
    
    String aggregateId;
    String aggregateType;
    String eventType;
    
    @Builder.Default
    Instant timestamp = Instant.now();
    
    long version;
    String payload;
    
    @Builder.Default
    String metadata = "{}";
    
    /**
     * Factory method for creating events from aggregates
     */
    public static <T> DomainEvent from(String aggregateId, 
                                        String aggregateType,
                                        String eventType,
                                        long version,
                                        T payload) {
        return DomainEvent.builder()
                .aggregateId(aggregateId)
                .aggregateType(aggregateType)
                .eventType(eventType)
                .version(version)
                .payload(toJson(payload))
                .build();
    }
    
    /**
     * Simple JSON serialization helper
     * In production, use Jackson ObjectMapper
     */
    private static <T> String toJson(T object) {
        // Simplified for demo - use proper JSON library in production
        if (object instanceof String) {
            return (String) object;
        }
        return object.toString();
    }
}

package com.eventsourcing.aggregate;

/**
 * Thrown when attempting to load an aggregate that doesn't exist
 */
public class AggregateNotFoundException extends RuntimeException {
    
    private final String aggregateId;
    
    public AggregateNotFoundException(String aggregateId) {
        super("Aggregate not found: " + aggregateId);
        this.aggregateId = aggregateId;
    }
    
    public String getAggregateId() {
        return aggregateId;
    }
}

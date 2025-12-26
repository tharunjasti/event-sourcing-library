package com.eventsourcing.store;

/**
 * Thrown when optimistic locking detects concurrent modification.
 * 
 * This happens when:
 * 1. Load aggregate at version N
 * 2. Another process appends events (now version N+2)
 * 3. Try to append expecting version N
 * 4. Version mismatch detected → throw exception
 * 
 * Caller should reload aggregate and retry the command.
 */
public class ConcurrencyException extends RuntimeException {
    
    private final String aggregateId;
    private final long expectedVersion;
    private final long actualVersion;
    
    public ConcurrencyException(String aggregateId, 
                                 long expectedVersion, 
                                 long actualVersion) {
        super(String.format(
                "Concurrency conflict for aggregate %s: expected version %d, actual version %d",
                aggregateId, expectedVersion, actualVersion));
        
        this.aggregateId = aggregateId;
        this.expectedVersion = expectedVersion;
        this.actualVersion = actualVersion;
    }
    
    public String getAggregateId() {
        return aggregateId;
    }
    
    public long getExpectedVersion() {
        return expectedVersion;
    }
    
    public long getActualVersion() {
        return actualVersion;
    }
}

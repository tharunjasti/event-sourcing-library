package com.eventsourcing.snapshot;

import lombok.Builder;
import lombok.Value;

import java.time.Instant;

/**
 * Snapshot of aggregate state at a specific version.
 * 
 * Performance optimization: instead of replaying 10,000 events,
 * load snapshot at version 9,000 and replay last 1,000 events.
 * 
 * Typical strategy:
 * - Create snapshot every N events (e.g., every 100)
 * - Or create snapshot when event count exceeds threshold
 * 
 * Trade-off:
 * - Faster loading (95%+ improvement for large aggregates)
 * - Additional storage overhead
 * - Snapshot serialization complexity
 */
@Value
@Builder
public class Snapshot {
    
    String aggregateId;
    String aggregateType;
    
    /**
     * Version of the aggregate when snapshot was taken
     */
    long version;
    
    /**
     * Serialized state of the aggregate
     */
    String state;
    
    /**
     * When this snapshot was created
     */
    @Builder.Default
    Instant createdAt = Instant.now();
    
    /**
     * Metadata about snapshot (compression, serialization format, etc.)
     */
    @Builder.Default
    String metadata = "{}";
}

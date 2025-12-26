package com.eventsourcing.snapshot;

import java.util.Optional;

/**
 * Repository for aggregate snapshots.
 * 
 * Snapshots are point-in-time captures of aggregate state.
 * Used to optimize event replay performance.
 * 
 * Implementations:
 * - Database (PostgreSQL, MongoDB) - queryable
 * - Object storage (S3, GCS) - cheap, scalable
 * - Redis - fast access
 */
public interface SnapshotStore {
    
    /**
     * Save a snapshot of aggregate state
     */
    void saveSnapshot(Snapshot snapshot);
    
    /**
     * Get latest snapshot for an aggregate
     */
    Optional<Snapshot> getLatestSnapshot(String aggregateId);
    
    /**
     * Get snapshot at or before a specific version
     */
    Optional<Snapshot> getSnapshotAtVersion(String aggregateId, long version);
    
    /**
     * Delete snapshots for an aggregate
     * (used when aggregate is deleted or for cleanup)
     */
    void deleteSnapshots(String aggregateId);
}

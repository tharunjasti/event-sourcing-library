package com.eventsourcing.snapshot;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory snapshot store implementation.
 * For demo/testing. In production, use database or object storage.
 */
@Slf4j
@Component
public class InMemorySnapshotStore implements SnapshotStore {
    
    // Map: aggregateId -> list of snapshots (sorted by version)
    private final Map<String, List<Snapshot>> snapshots = new ConcurrentHashMap<>();
    
    @Override
    public void saveSnapshot(Snapshot snapshot) {
        snapshots.computeIfAbsent(snapshot.getAggregateId(), k -> new ArrayList<>())
                .add(snapshot);
        
        // Keep snapshots sorted by version
        snapshots.get(snapshot.getAggregateId())
                .sort(Comparator.comparingLong(Snapshot::getVersion));
        
        log.debug("Saved snapshot for aggregate {} at version {}", 
                snapshot.getAggregateId(), snapshot.getVersion());
    }
    
    @Override
    public Optional<Snapshot> getLatestSnapshot(String aggregateId) {
        List<Snapshot> list = snapshots.get(aggregateId);
        if (list == null || list.isEmpty()) {
            return Optional.empty();
        }
        
        // Last element is latest (list is sorted)
        return Optional.of(list.get(list.size() - 1));
    }
    
    @Override
    public Optional<Snapshot> getSnapshotAtVersion(String aggregateId, long version) {
        List<Snapshot> list = snapshots.get(aggregateId);
        if (list == null || list.isEmpty()) {
            return Optional.empty();
        }
        
        // Find largest snapshot version <= requested version
        Snapshot result = null;
        for (Snapshot snapshot : list) {
            if (snapshot.getVersion() <= version) {
                result = snapshot;
            } else {
                break;
            }
        }
        
        return Optional.ofNullable(result);
    }
    
    @Override
    public void deleteSnapshots(String aggregateId) {
        snapshots.remove(aggregateId);
        log.debug("Deleted snapshots for aggregate {}", aggregateId);
    }
}

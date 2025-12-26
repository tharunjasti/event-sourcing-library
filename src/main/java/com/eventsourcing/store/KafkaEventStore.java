package com.eventsourcing.store;

import com.eventsourcing.core.Event;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Kafka-based event store implementation.
 * 
 * Architecture:
 * - One Kafka topic per aggregate type (e.g., "orders-events", "accounts-events")
 * - Aggregate ID as message key (ensures ordering per aggregate)
 * - Event as message value (JSON serialized)
 * - Log compaction for snapshot support
 * 
 * Benefits of Kafka:
 * - High throughput (50K+ events/sec)
 * - Distributed, replicated storage
 * - Event streaming capabilities
 * - Natural fit for event sourcing (append-only log)
 * 
 * Trade-offs:
 * - Eventually consistent reads (vs ACID database)
 * - Requires Kafka infrastructure
 * - More complex querying than SQL
 */
@Slf4j
@Component
public class KafkaEventStore implements EventStore {
    
    private final KafkaProducer<String, String> producer;
    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper objectMapper;
    
    // In-memory cache of current versions for optimistic locking
    // In production, you'd use Redis or a database
    private final Map<String, Long> versionCache = new ConcurrentHashMap<>();
    
    // Topic naming: {aggregateType}-events
    private static final String TOPIC_SUFFIX = "-events";
    
    public KafkaEventStore(KafkaProducer<String, String> producer,
                           KafkaConsumer<String, String> consumer,
                           ObjectMapper objectMapper) {
        this.producer = producer;
        this.consumer = consumer;
        this.objectMapper = objectMapper;
    }
    
    @Override
    public void appendEvents(String aggregateId, 
                             List<Event> events, 
                             long expectedVersion) {
        
        if (events.isEmpty()) {
            return;
        }
        
        // Optimistic locking check
        long currentVersion = getCurrentVersion(aggregateId).orElse(0L);
        if (currentVersion != expectedVersion) {
            throw new ConcurrencyException(aggregateId, expectedVersion, currentVersion);
        }
        
        // Get topic from first event's aggregate type
        String topic = getTopicName(events.get(0).getAggregateType());
        
        try {
            for (Event event : events) {
                String eventJson = objectMapper.writeValueAsString(event);
                
                // Key = aggregateId ensures ordering within aggregate
                ProducerRecord<String, String> record = 
                        new ProducerRecord<>(topic, aggregateId, eventJson);
                
                // Synchronous send for consistency
                // In production, consider async with callback
                producer.send(record).get();
                
                log.debug("Appended event: {} for aggregate: {}", 
                        event.getEventType(), aggregateId);
            }
            
            // Update version cache
            Event lastEvent = events.get(events.size() - 1);
            versionCache.put(aggregateId, lastEvent.getVersion());
            
        } catch (Exception e) {
            log.error("Failed to append events for aggregate: {}", aggregateId, e);
            throw new EventStoreException("Failed to append events", e);
        }
    }
    
    @Override
    public List<Event> getEvents(String aggregateId) {
        return getEventsFrom(aggregateId, 0);
    }
    
    @Override
    public List<Event> getEventsFrom(String aggregateId, long fromVersion) {
        List<Event> events = new ArrayList<>();
        
        // In production, use Kafka Streams or consumer groups for better performance
        // This is a simplified synchronous implementation
        try {
            // Consume from all event topics
            // Real implementation would filter by aggregate type
            ConsumerRecords<String, String> records = 
                    consumer.poll(Duration.ofSeconds(5));
            
            for (ConsumerRecord<String, String> record : records) {
                if (record.key().equals(aggregateId)) {
                    Event event = objectMapper.readValue(
                            record.value(), 
                            Event.class);
                    
                    if (event.getVersion() >= fromVersion) {
                        events.add(event);
                    }
                }
            }
            
            // Sort by version (should already be ordered, but ensures it)
            events.sort(Comparator.comparingLong(Event::getVersion));
            
        } catch (Exception e) {
            log.error("Failed to get events for aggregate: {}", aggregateId, e);
            throw new EventStoreException("Failed to retrieve events", e);
        }
        
        return events;
    }
    
    @Override
    public Optional<Long> getCurrentVersion(String aggregateId) {
        // Check cache first
        if (versionCache.containsKey(aggregateId)) {
            return Optional.of(versionCache.get(aggregateId));
        }
        
        // Load from Kafka
        List<Event> events = getEvents(aggregateId);
        if (events.isEmpty()) {
            return Optional.empty();
        }
        
        long version = events.get(events.size() - 1).getVersion();
        versionCache.put(aggregateId, version);
        return Optional.of(version);
    }
    
    @Override
    public boolean exists(String aggregateId) {
        return getCurrentVersion(aggregateId).isPresent();
    }
    
    @Override
    public List<Event> getEventsByType(String eventType) {
        List<Event> matchingEvents = new ArrayList<>();
        
        try {
            ConsumerRecords<String, String> records = 
                    consumer.poll(Duration.ofSeconds(5));
            
            for (ConsumerRecord<String, String> record : records) {
                Event event = objectMapper.readValue(
                        record.value(), 
                        Event.class);
                
                if (event.getEventType().equals(eventType)) {
                    matchingEvents.add(event);
                }
            }
            
        } catch (Exception e) {
            log.error("Failed to get events by type: {}", eventType, e);
            throw new EventStoreException("Failed to retrieve events by type", e);
        }
        
        return matchingEvents;
    }
    
    /**
     * Get Kafka topic name for aggregate type
     */
    private String getTopicName(String aggregateType) {
        return aggregateType.toLowerCase() + TOPIC_SUFFIX;
    }
}

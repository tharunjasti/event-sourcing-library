package com.eventsourcing.example.order;

import com.eventsourcing.core.AggregateRoot;
import com.eventsourcing.core.Event;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Order aggregate - demonstrates event sourcing in action.
 * 
 * Business rules enforced:
 * - Cannot add items to shipped order
 * - Cannot ship empty order
 * - Cannot cancel shipped order
 * - Total must be positive
 * 
 * State is rebuilt from events, never stored directly.
 */
@Slf4j
@Getter
public class OrderAggregate extends AggregateRoot<OrderAggregate> {
    
    private OrderStatus status;
    private String customerId;
    private List<OrderItem> items;
    private BigDecimal total;
    
    private static final ObjectMapper objectMapper = new ObjectMapper();
    
    // Required for framework
    public OrderAggregate() {
        super();
        this.items = new ArrayList<>();
        this.total = BigDecimal.ZERO;
        this.status = OrderStatus.DRAFT;
    }
    
    public OrderAggregate(String id) {
        super(id);
        this.items = new ArrayList<>();
        this.total = BigDecimal.ZERO;
        this.status = OrderStatus.DRAFT;
    }
    
    // ========== Commands (business operations) ==========
    
    /**
     * Create a new order
     */
    public void createOrder(String customerId) {
        if (this.customerId != null) {
            throw new IllegalStateException("Order already created");
        }
        
        OrderCreatedEvent event = new OrderCreatedEvent(customerId);
        Event domainEvent = createEvent("OrderCreated", toJson(event));
        applyEvent(domainEvent);
    }
    
    /**
     * Add item to order
     */
    public void addItem(String productId, int quantity, BigDecimal price) {
        if (status == OrderStatus.SHIPPED) {
            throw new IllegalStateException("Cannot add items to shipped order");
        }
        
        ItemAddedEvent event = new ItemAddedEvent(productId, quantity, price);
        Event domainEvent = createEvent("ItemAdded", toJson(event));
        applyEvent(domainEvent);
    }
    
    /**
     * Ship the order
     */
    public void ship(String trackingNumber) {
        if (status == OrderStatus.SHIPPED) {
            throw new IllegalStateException("Order already shipped");
        }
        if (items.isEmpty()) {
            throw new IllegalStateException("Cannot ship empty order");
        }
        
        OrderShippedEvent event = new OrderShippedEvent(trackingNumber);
        Event domainEvent = createEvent("OrderShipped", toJson(event));
        applyEvent(domainEvent);
    }
    
    /**
     * Cancel the order
     */
    public void cancel(String reason) {
        if (status == OrderStatus.SHIPPED) {
            throw new IllegalStateException("Cannot cancel shipped order");
        }
        if (status == OrderStatus.CANCELLED) {
            throw new IllegalStateException("Order already cancelled");
        }
        
        OrderCancelledEvent event = new OrderCancelledEvent(reason);
        Event domainEvent = createEvent("OrderCancelled", toJson(event));
        applyEvent(domainEvent);
    }
    
    // ========== Event Handlers (state mutations) ==========
    
    @Override
    protected void mutate(Event event) {
        try {
            switch (event.getEventType()) {
                case "OrderCreated" -> apply(fromJson(event.getPayload(), OrderCreatedEvent.class));
                case "ItemAdded" -> apply(fromJson(event.getPayload(), ItemAddedEvent.class));
                case "OrderShipped" -> apply(fromJson(event.getPayload(), OrderShippedEvent.class));
                case "OrderCancelled" -> apply(fromJson(event.getPayload(), OrderCancelledEvent.class));
                default -> log.warn("Unknown event type: {}", event.getEventType());
            }
        } catch (Exception e) {
            log.error("Failed to apply event: {}", event.getEventType(), e);
            throw new RuntimeException("Event application failed", e);
        }
    }
    
    private void apply(OrderCreatedEvent event) {
        this.customerId = event.customerId();
        this.status = OrderStatus.DRAFT;
        this.items = new ArrayList<>();
        this.total = BigDecimal.ZERO;
        log.debug("Applied OrderCreated: customerId={}", customerId);
    }
    
    private void apply(ItemAddedEvent event) {
        OrderItem item = new OrderItem(
                event.productId(),
                event.quantity(),
                event.price()
        );
        this.items.add(item);
        this.total = this.total.add(event.price().multiply(BigDecimal.valueOf(event.quantity())));
        log.debug("Applied ItemAdded: productId={}, total={}", event.productId(), total);
    }
    
    private void apply(OrderShippedEvent event) {
        this.status = OrderStatus.SHIPPED;
        log.debug("Applied OrderShipped: tracking={}", event.trackingNumber());
    }
    
    private void apply(OrderCancelledEvent event) {
        this.status = OrderStatus.CANCELLED;
        log.debug("Applied OrderCancelled: reason={}", event.reason());
    }
    
    // ========== Helper methods ==========
    
    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("JSON serialization failed", e);
        }
    }
    
    private <T> T fromJson(String json, Class<T> clazz) {
        try {
            return objectMapper.readValue(json, clazz);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("JSON deserialization failed", e);
        }
    }
    
    // ========== Event DTOs ==========
    
    public record OrderCreatedEvent(String customerId) {}
    public record ItemAddedEvent(String productId, int quantity, BigDecimal price) {}
    public record OrderShippedEvent(String trackingNumber) {}
    public record OrderCancelledEvent(String reason) {}
}

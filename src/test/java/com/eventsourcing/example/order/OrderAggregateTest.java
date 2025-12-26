package com.eventsourcing.example.order;

import com.eventsourcing.core.Event;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for OrderAggregate demonstrating event sourcing concepts
 */
class OrderAggregateTest {
    
    private OrderAggregate order;
    
    @BeforeEach
    void setUp() {
        order = new OrderAggregate();
    }
    
    @Test
    @DisplayName("Should create order and produce OrderCreated event")
    void shouldCreateOrder() {
        // When
        order.createOrder("customer-123");
        
        // Then
        assertEquals("customer-123", order.getCustomerId());
        assertEquals(OrderStatus.DRAFT, order.getStatus());
        assertEquals(1, order.getVersion());
        
        List<Event> events = order.getUncommittedEvents();
        assertEquals(1, events.size());
        assertEquals("OrderCreated", events.get(0).getEventType());
    }
    
    @Test
    @DisplayName("Should add items and calculate total correctly")
    void shouldAddItemsAndCalculateTotal() {
        // Given
        order.createOrder("customer-123");
        
        // When
        order.addItem("product-1", 2, new BigDecimal("10.00"));
        order.addItem("product-2", 1, new BigDecimal("15.00"));
        
        // Then
        assertEquals(2, order.getItems().size());
        assertEquals(new BigDecimal("35.00"), order.getTotal());
        assertEquals(3, order.getVersion());
        
        List<Event> events = order.getUncommittedEvents();
        assertEquals(3, events.size());
    }
    
    @Test
    @DisplayName("Should ship order successfully")
    void shouldShipOrder() {
        // Given
        order.createOrder("customer-123");
        order.addItem("product-1", 1, new BigDecimal("10.00"));
        
        // When
        order.ship("TRACK-123");
        
        // Then
        assertEquals(OrderStatus.SHIPPED, order.getStatus());
        assertEquals(3, order.getVersion());
    }
    
    @Test
    @DisplayName("Should not allow adding items to shipped order")
    void shouldNotAddItemsToShippedOrder() {
        // Given
        order.createOrder("customer-123");
        order.addItem("product-1", 1, new BigDecimal("10.00"));
        order.ship("TRACK-123");
        
        // When/Then
        assertThrows(IllegalStateException.class, () -> {
            order.addItem("product-2", 1, new BigDecimal("5.00"));
        });
    }
    
    @Test
    @DisplayName("Should not ship empty order")
    void shouldNotShipEmptyOrder() {
        // Given
        order.createOrder("customer-123");
        
        // When/Then
        assertThrows(IllegalStateException.class, () -> {
            order.ship("TRACK-123");
        });
    }
    
    @Test
    @DisplayName("Should cancel order successfully")
    void shouldCancelOrder() {
        // Given
        order.createOrder("customer-123");
        order.addItem("product-1", 1, new BigDecimal("10.00"));
        
        // When
        order.cancel("Customer changed mind");
        
        // Then
        assertEquals(OrderStatus.CANCELLED, order.getStatus());
    }
    
    @Test
    @DisplayName("Should not cancel shipped order")
    void shouldNotCancelShippedOrder() {
        // Given
        order.createOrder("customer-123");
        order.addItem("product-1", 1, new BigDecimal("10.00"));
        order.ship("TRACK-123");
        
        // When/Then
        assertThrows(IllegalStateException.class, () -> {
            order.cancel("Too late");
        });
    }
    
    @Test
    @DisplayName("Should rebuild state from events (event replay)")
    void shouldRebuildFromEvents() {
        // Given: Create order with some events
        order.createOrder("customer-123");
        order.addItem("product-1", 2, new BigDecimal("10.00"));
        order.addItem("product-2", 1, new BigDecimal("15.00"));
        
        List<Event> events = order.getUncommittedEvents();
        
        // When: Create new aggregate and replay events
        OrderAggregate replayedOrder = new OrderAggregate(order.getId());
        for (Event event : events) {
            replayedOrder.replayEvent(event);
        }
        
        // Then: State should match original
        assertEquals(order.getCustomerId(), replayedOrder.getCustomerId());
        assertEquals(order.getStatus(), replayedOrder.getStatus());
        assertEquals(order.getItems().size(), replayedOrder.getItems().size());
        assertEquals(order.getTotal(), replayedOrder.getTotal());
        assertEquals(order.getVersion(), replayedOrder.getVersion());
        
        // But replayed order should have no uncommitted events
        assertEquals(0, replayedOrder.getUncommittedEvents().size());
    }
    
    @Test
    @DisplayName("Events should be ordered by version")
    void eventsShouldBeOrderedByVersion() {
        // Given
        order.createOrder("customer-123");
        order.addItem("product-1", 1, new BigDecimal("10.00"));
        order.addItem("product-2", 1, new BigDecimal("15.00"));
        order.ship("TRACK-123");
        
        // When
        List<Event> events = order.getUncommittedEvents();
        
        // Then
        assertEquals(4, events.size());
        for (int i = 0; i < events.size(); i++) {
            assertEquals(i + 1, events.get(i).getVersion());
        }
    }

}

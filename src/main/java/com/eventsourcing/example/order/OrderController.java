package com.eventsourcing.example.order;

import com.eventsourcing.aggregate.AggregateRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

/**
 * REST API demonstrating event sourcing with Order aggregate.
 * 
 * Shows complete flow:
 * 1. Create order (command)
 * 2. Add items (commands)
 * 3. Ship order (command)
 * 4. Get order (query - rebuilds from events)
 * 
 * This is CQRS in action: Commands change state via events,
 * Queries rebuild state from event store.
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
public class OrderController {
    
    private final AggregateRepository repository;
    
    public OrderController(AggregateRepository repository) {
        this.repository = repository;
    }
    
    /**
     * Create a new order
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> createOrder(@RequestBody CreateOrderRequest request) {
        try {
            OrderAggregate order = new OrderAggregate();
            order.createOrder(request.customerId());
            
            repository.save(order);
            
            Map<String, Object> response = new HashMap<>();
            response.put("orderId", order.getId());
            response.put("customerId", order.getCustomerId());
            response.put("status", order.getStatus());
            response.put("version", order.getVersion());
            
            log.info("Created order: {}", order.getId());
            return ResponseEntity.status(HttpStatus.CREATED).body(response);
            
        } catch (Exception e) {
            log.error("Failed to create order", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }
    
    /**
     * Add item to order
     */
    @PostMapping("/{orderId}/items")
    public ResponseEntity<Map<String, Object>> addItem(
            @PathVariable String orderId,
            @RequestBody AddItemRequest request) {
        
        try {
            OrderAggregate order = repository.load(orderId, OrderAggregate.class);
            order.addItem(request.productId(), request.quantity(), request.price());
            
            repository.save(order);
            
            Map<String, Object> response = new HashMap<>();
            response.put("orderId", order.getId());
            response.put("itemCount", order.getItems().size());
            response.put("total", order.getTotal());
            response.put("version", order.getVersion());
            
            log.info("Added item to order {}: {}", orderId, request.productId());
            return ResponseEntity.ok(response);
            
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            log.error("Failed to add item", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }
    
    /**
     * Ship the order
     */
    @PostMapping("/{orderId}/ship")
    public ResponseEntity<Map<String, Object>> shipOrder(
            @PathVariable String orderId,
            @RequestBody ShipOrderRequest request) {
        
        try {
            OrderAggregate order = repository.load(orderId, OrderAggregate.class);
            order.ship(request.trackingNumber());
            
            repository.save(order);
            
            Map<String, Object> response = new HashMap<>();
            response.put("orderId", order.getId());
            response.put("status", order.getStatus());
            response.put("trackingNumber", request.trackingNumber());
            response.put("version", order.getVersion());
            
            log.info("Shipped order {}: {}", orderId, request.trackingNumber());
            return ResponseEntity.ok(response);
            
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            log.error("Failed to ship order", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }
    
    /**
     * Cancel order
     */
    @PostMapping("/{orderId}/cancel")
    public ResponseEntity<Map<String, Object>> cancelOrder(
            @PathVariable String orderId,
            @RequestBody CancelOrderRequest request) {
        
        try {
            OrderAggregate order = repository.load(orderId, OrderAggregate.class);
            order.cancel(request.reason());
            
            repository.save(order);
            
            Map<String, Object> response = new HashMap<>();
            response.put("orderId", order.getId());
            response.put("status", order.getStatus());
            response.put("version", order.getVersion());
            
            log.info("Cancelled order {}: {}", orderId, request.reason());
            return ResponseEntity.ok(response);
            
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            log.error("Failed to cancel order", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }
    
    /**
     * Get order details (query - rebuilds from events)
     */
    @GetMapping("/{orderId}")
    public ResponseEntity<Map<String, Object>> getOrder(@PathVariable String orderId) {
        try {
            OrderAggregate order = repository.load(orderId, OrderAggregate.class);
            
            Map<String, Object> response = new HashMap<>();
            response.put("orderId", order.getId());
            response.put("customerId", order.getCustomerId());
            response.put("status", order.getStatus());
            response.put("items", order.getItems());
            response.put("total", order.getTotal());
            response.put("version", order.getVersion());
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to get order", e);
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "Order not found"));
        }
    }
    
    // Request DTOs
    public record CreateOrderRequest(String customerId) {}
    public record AddItemRequest(String productId, int quantity, BigDecimal price) {}
    public record ShipOrderRequest(String trackingNumber) {}
    public record CancelOrderRequest(String reason) {}
}

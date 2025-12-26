package com.eventsourcing.example.order;

/**
 * Order lifecycle states
 */
public enum OrderStatus {
    DRAFT,      // Order created, items being added
    SHIPPED,    // Order shipped to customer
    CANCELLED   // Order cancelled before shipping
}

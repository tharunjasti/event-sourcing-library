package com.eventsourcing.example.order;

import lombok.Value;

import java.math.BigDecimal;

/**
 * Order line item - immutable value object
 */
@Value
public class OrderItem {
    String productId;
    int quantity;
    BigDecimal price;
    
    public BigDecimal getLineTotal() {
        return price.multiply(BigDecimal.valueOf(quantity));
    }
}

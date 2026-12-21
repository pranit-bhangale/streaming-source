package org.wiki.source.model;

import java.math.BigDecimal;
import java.time.Instant;

public record Order(
        long id, String orderId, String product, int quantity,
        BigDecimal amount, Status status, Instant updatedAt
) {

    public enum Status {PLACED, PACKED, SHIPPED, DELIVERED, CANCELLED}
}

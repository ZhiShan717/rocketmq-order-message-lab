package com.example.ordermq.model;

import java.time.Instant;

public record LabOrder(String orderId, OrderStatus status, Instant createdAt, Instant updatedAt) {
}

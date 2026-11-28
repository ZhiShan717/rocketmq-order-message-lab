package com.example.ordermq.model;

public record DelayOrderMessage(String orderId, long createdAtMillis) {
}

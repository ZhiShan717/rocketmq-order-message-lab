package com.example.ordermq.model;

public record OrderEvent(String orderId, int seq, String event) {
}

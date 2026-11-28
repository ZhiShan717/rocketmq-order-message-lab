package com.example.ordermq.service;

import com.example.ordermq.model.OrderEvent;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class SequenceTracker {
    private static final List<String> EVENTS = List.of("CREATE", "PAY", "SHIP");
    private final ConcurrentMap<String, List<Delivery>> orders = new ConcurrentHashMap<>();

    public boolean record(OrderEvent event, int queueId, long queueOffset) {
        Assert.hasText(event.orderId(), "orderId must not be blank");
        if (event.seq() < 1 || event.seq() > 3 || !EVENTS.get(event.seq() - 1).equals(event.event())) {
            throw new IllegalArgumentException("Expected CREATE/PAY/SHIP with seq 1/2/3");
        }
        List<Delivery> received = orders.computeIfAbsent(event.orderId(), key -> new ArrayList<>());
        synchronized (received) {
            if (event.seq() <= received.size()) {
                // At-least-once re-delivery must not apply a completed transition twice.
                return false;
            }
            if (event.seq() != received.size() + 1) {
                throw new IllegalStateException("Out-of-order event for " + event.orderId());
            }
            if (!received.isEmpty()) {
                Delivery last = received.get(received.size() - 1);
                if (queueId != last.queueId() || queueOffset <= last.queueOffset()) {
                    throw new IllegalStateException("Same order must follow one queue with increasing offsets");
                }
            }
            // Append on arrival. Never sort by sequence number, time or queue offset.
            received.add(new Delivery(event.seq(), event.event(), queueId, queueOffset));
            return true;
        }
    }

    public Snapshot snapshot(String orderId) {
        List<Delivery> received = orders.get(orderId);
        if (received == null) {
            return new Snapshot(orderId, false, List.of());
        }
        synchronized (received) {
            return new Snapshot(orderId, received.size() == 3, List.copyOf(received));
        }
    }

    public record Delivery(int seq, String event, int queueId, long queueOffset) {
    }

    public record Snapshot(String orderId, boolean complete, List<Delivery> received) {
    }
}

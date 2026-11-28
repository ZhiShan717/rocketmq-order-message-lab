package com.example.ordermq.web;

import com.example.ordermq.messaging.DelayOrderConsumer;
import com.example.ordermq.messaging.OrderlyOrderProducer;
import com.example.ordermq.model.LabOrder;
import com.example.ordermq.service.OrderService;
import com.example.ordermq.service.SequenceTracker;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

@RestController
public class OrderController {
    private final OrderService orders;
    private final OrderlyOrderProducer orderly;
    private final SequenceTracker tracker;
    private final DelayOrderConsumer delay;

    public OrderController(OrderService orders, OrderlyOrderProducer orderly,
                           SequenceTracker tracker, DelayOrderConsumer delay) {
        this.orders = orders;
        this.orderly = orderly;
        this.tracker = tracker;
        this.delay = delay;
    }

    @GetMapping("/api/health")
    public Map<String, String> health() {
        return Map.of("status", "UP", "application", "rocketmq-order-lab");
    }

    @PostMapping("/api/orders/{id}")
    public LabOrder create(@PathVariable("id") String id) {
        return orders.create(id);
    }

    @PostMapping("/api/orders/{id}/pay")
    public LabOrder pay(@PathVariable("id") String id) {
        return orders.pay(id);
    }

    @GetMapping("/api/orders/{id}")
    public LabOrder get(@PathVariable("id") String id) {
        return orders.get(id);
    }

    @GetMapping("/api/delay/{id}")
    public ResponseEntity<DelayOrderConsumer.Receipt> receipt(@PathVariable("id") String id) {
        return ResponseEntity.of(java.util.Optional.ofNullable(delay.receipt(id)));
    }

    @PostMapping("/api/sequence/{id}/demo")
    public List<OrderlyOrderProducer.Sent> sendSequence(@PathVariable("id") String id) {
        return orderly.sendDemo(id);
    }

    @GetMapping("/api/sequence/{id}")
    public SequenceTracker.Snapshot sequence(@PathVariable("id") String id) {
        return tracker.snapshot(id);
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<Map<String, String>> notFound(NoSuchElementException error) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", error.getMessage()));
    }

    @ExceptionHandler({IllegalStateException.class, DataIntegrityViolationException.class})
    public ResponseEntity<Map<String, String>> conflict(RuntimeException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", error.getMessage()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> invalid(IllegalArgumentException error) {
        return ResponseEntity.badRequest().body(Map.of("error", error.getMessage()));
    }
}

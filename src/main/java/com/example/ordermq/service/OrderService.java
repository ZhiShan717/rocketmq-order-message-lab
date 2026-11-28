package com.example.ordermq.service;

import com.example.ordermq.messaging.DelayOrderProducer;
import com.example.ordermq.model.DelayOrderMessage;
import com.example.ordermq.model.LabOrder;
import com.example.ordermq.model.OrderStatus;
import com.example.ordermq.repository.OrderRepository;
import org.springframework.stereotype.Service;

import java.util.NoSuchElementException;

@Service
public class OrderService {
    private final OrderRepository repository;
    private final DelayOrderProducer producer;

    public OrderService(OrderRepository repository, DelayOrderProducer producer) {
        this.repository = repository;
        this.producer = producer;
    }

    public LabOrder create(String orderId) {
        LabOrder order = repository.create(orderId);
        producer.send(new DelayOrderMessage(orderId, order.createdAt().toEpochMilli()));
        return order;
    }

    public LabOrder get(String orderId) {
        return repository.find(orderId).orElseThrow(() -> new NoSuchElementException("Order not found"));
    }

    public LabOrder pay(String orderId) {
        repository.payIfUnpaid(orderId);
        LabOrder order = get(orderId);
        if (order.status() != OrderStatus.PAID) {
            throw new IllegalStateException("A cancelled order cannot be paid");
        }
        return order;
    }
}

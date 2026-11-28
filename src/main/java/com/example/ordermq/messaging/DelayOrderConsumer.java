package com.example.ordermq.messaging;

import com.example.ordermq.model.DelayOrderMessage;
import com.example.ordermq.repository.OrderRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQPushConsumerLifecycleListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
@RocketMQMessageListener(topic = "${app.mq.delay-topic}", consumerGroup = "${app.mq.delay-group}",
        consumeThreadNumber = 2, consumeThreadMax = 2)
public class DelayOrderConsumer implements RocketMQListener<MessageExt>, RocketMQPushConsumerLifecycleListener {
    private static final Logger log = LoggerFactory.getLogger(DelayOrderConsumer.class);
    private final OrderRepository repository;
    private final ObjectMapper mapper;
    private final Map<String, Receipt> receipts = new ConcurrentHashMap<>();

    public DelayOrderConsumer(OrderRepository repository, ObjectMapper mapper) {
        this.repository = repository;
        this.mapper = mapper;
    }

    @Override
    public void prepareStart(DefaultMQPushConsumer consumer) {
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
    }

    @Override
    public void onMessage(MessageExt message) {
        try {
            DelayOrderMessage payload = mapper.readValue(message.getBody(), DelayOrderMessage.class);
            String before = repository.find(payload.orderId()).map(order -> order.status().name()).orElse("MISSING");
            // Status predicate and cancellation are one atomic SQL update, protecting concurrent payment.
            boolean cancelled = repository.cancelIfUnpaid(payload.orderId()) == 1;
            String after = repository.find(payload.orderId()).map(order -> order.status().name()).orElse("MISSING");
            Receipt receipt = new Receipt(payload.orderId(), before, after, cancelled,
                    System.currentTimeMillis() - payload.createdAtMillis(), message.getQueueId(), message.getQueueOffset());
            receipts.put(payload.orderId(), receipt);
            log.info("DELAY_RECEIVED orderId={} elapsedMs={} before={} after={} cancelled={} queueId={} queueOffset={}",
                    receipt.orderId(), receipt.elapsedMs(), before, after, cancelled,
                    receipt.queueId(), receipt.queueOffset());
        } catch (IOException exception) {
            throw new IllegalArgumentException("Invalid delay order JSON", exception);
        }
    }

    public Receipt receipt(String orderId) {
        return receipts.get(orderId);
    }

    public record Receipt(String orderId, String before, String after, boolean cancelled,
                          long elapsedMs, int queueId, long queueOffset) {
    }
}

package com.example.ordermq.messaging;

import com.example.ordermq.model.OrderEvent;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class OrderlyOrderProducer {
    private static final Logger log = LoggerFactory.getLogger(OrderlyOrderProducer.class);
    private final RocketMQTemplate template;
    private final String topic;
    private final Set<String> sentOrders = ConcurrentHashMap.newKeySet();

    public OrderlyOrderProducer(RocketMQTemplate template, @Value("${app.mq.sequence-topic}") String topic) {
        this.template = template;
        this.topic = topic;
    }

    public List<Sent> sendDemo(String orderId) {
        Assert.isTrue(orderId != null && orderId.matches("[A-Za-z0-9_-]{1,80}"), "Invalid orderId");
        if (!sentOrders.add(orderId)) {
            throw new IllegalStateException("Use a fresh orderId for each sequence demonstration");
        }
        List<Sent> sent = new ArrayList<>();
        List<String> events = List.of("CREATE", "PAY", "SHIP");
        for (int index = 0; index < events.size(); index++) {
            OrderEvent payload = new OrderEvent(orderId, index + 1, events.get(index));
            SendResult result = template.syncSendOrderly(topic,
                    MessageBuilder.withPayload(payload).build(), orderId, 5000);
            if (result.getSendStatus() != SendStatus.SEND_OK) {
                throw new IllegalStateException("Ordered message was not accepted: " + result.getSendStatus());
            }
            Sent receipt = new Sent(orderId, payload.seq(), payload.event(),
                    result.getMessageQueue().getQueueId(), result.getQueueOffset(), result.getMsgId());
            sent.add(receipt);
            log.info("ORDERLY_SENT orderId={} hashKey={} seq={} event={} queueId={} queueOffset={} msgId={}",
                    orderId, orderId, receipt.seq(), receipt.event(), receipt.queueId(),
                    receipt.queueOffset(), receipt.msgId());
        }
        return List.copyOf(sent);
    }

    public record Sent(String orderId, int seq, String event, int queueId, long queueOffset, String msgId) {
    }
}

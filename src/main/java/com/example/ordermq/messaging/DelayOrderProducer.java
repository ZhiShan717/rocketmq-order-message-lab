package com.example.ordermq.messaging;

import com.example.ordermq.model.DelayOrderMessage;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

@Component
public class DelayOrderProducer {
    public static final int DELAY_LEVEL = 4; // Broker default: 1s 5s 10s 30s ...
    private static final Logger log = LoggerFactory.getLogger(DelayOrderProducer.class);
    private final RocketMQTemplate template;
    private final String topic;

    public DelayOrderProducer(RocketMQTemplate template, @Value("${app.mq.delay-topic}") String topic) {
        this.template = template;
        this.topic = topic;
    }

    public SendResult send(DelayOrderMessage payload) {
        SendResult result = template.syncSend(topic,
                MessageBuilder.withPayload(payload).build(), 5000, DELAY_LEVEL);
        if (result.getSendStatus() != SendStatus.SEND_OK) {
            throw new IllegalStateException("Delay message was not accepted: " + result.getSendStatus());
        }
        log.info("DELAY_SENT orderId={} delayLevel={} expectedDelaySeconds=30 msgId={} queueId={} offset={}",
                payload.orderId(), DELAY_LEVEL, result.getMsgId(),
                result.getMessageQueue().getQueueId(), result.getQueueOffset());
        return result;
    }
}

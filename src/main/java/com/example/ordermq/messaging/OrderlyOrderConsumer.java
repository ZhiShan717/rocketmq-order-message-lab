package com.example.ordermq.messaging;

import com.example.ordermq.model.OrderEvent;
import com.example.ordermq.service.SequenceTracker;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQPushConsumerLifecycleListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
@RocketMQMessageListener(topic = "${app.mq.sequence-topic}", consumerGroup = "${app.mq.sequence-group}",
        consumeMode = ConsumeMode.ORDERLY, consumeThreadNumber = 2, consumeThreadMax = 2)
public class OrderlyOrderConsumer implements RocketMQListener<MessageExt>, RocketMQPushConsumerLifecycleListener {
    private static final Logger log = LoggerFactory.getLogger(OrderlyOrderConsumer.class);
    private final SequenceTracker tracker;
    private final ObjectMapper mapper;

    public OrderlyOrderConsumer(SequenceTracker tracker, ObjectMapper mapper) {
        this.tracker = tracker;
        this.mapper = mapper;
    }

    @Override
    public void prepareStart(DefaultMQPushConsumer consumer) {
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
    }

    @Override
    public void onMessage(MessageExt message) {
        try {
            OrderEvent event = mapper.readValue(message.getBody(), OrderEvent.class);
            log.info("ORDERLY_RECEIVED orderId={} seq={} event={} queueId={} queueOffset={} msgId={}",
                    event.orderId(), event.seq(), event.event(), message.getQueueId(),
                    message.getQueueOffset(), message.getMsgId());
            boolean accepted = tracker.record(event, message.getQueueId(), message.getQueueOffset());
            log.info("ORDERLY_VALIDATED orderId={} seq={} accepted={} complete={}", event.orderId(),
                    event.seq(), accepted, tracker.snapshot(event.orderId()).complete());
        } catch (IOException exception) {
            throw new IllegalArgumentException("Invalid ordered event JSON", exception);
        }
    }
}

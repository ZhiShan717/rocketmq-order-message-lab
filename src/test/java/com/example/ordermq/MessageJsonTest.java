package com.example.ordermq;

import com.example.ordermq.model.DelayOrderMessage;
import com.example.ordermq.model.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MessageJsonTest {
    @Test
    void recordPayloadsRoundTripThroughRealJacksonJson() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        DelayOrderMessage delay = new DelayOrderMessage("A", 123456789L);
        OrderEvent event = new OrderEvent("A", 2, "PAY");
        assertEquals(delay, mapper.readValue(mapper.writeValueAsBytes(delay), DelayOrderMessage.class));
        assertEquals(event, mapper.readValue(mapper.writeValueAsBytes(event), OrderEvent.class));
    }
}

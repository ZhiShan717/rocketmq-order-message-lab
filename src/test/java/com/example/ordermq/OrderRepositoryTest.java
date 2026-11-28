package com.example.ordermq;

import com.example.ordermq.model.OrderStatus;
import com.example.ordermq.repository.OrderRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabase;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseBuilder;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseType;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderRepositoryTest {
    private EmbeddedDatabase database;
    private OrderRepository orders;

    @BeforeEach
    void openRealH2() {
        database = new EmbeddedDatabaseBuilder().setName("order-test-" + UUID.randomUUID())
                .setType(EmbeddedDatabaseType.H2).addScript("schema.sql").build();
        orders = new OrderRepository(new JdbcTemplate(database));
    }

    @AfterEach
    void closeDatabase() {
        database.shutdown();
    }

    @Test
    void unpaidOrderIsCancelledAndRepeatedDeliveryIsIdempotent() {
        orders.create("unpaid");
        assertEquals(1, orders.cancelIfUnpaid("unpaid"));
        assertEquals(0, orders.cancelIfUnpaid("unpaid"));
        assertEquals(OrderStatus.CANCELLED, orders.find("unpaid").orElseThrow().status());
    }

    @Test
    void paidOrderIsProtectedFromDelayedCancellation() {
        orders.create("paid");
        assertEquals(1, orders.payIfUnpaid("paid"));
        assertEquals(0, orders.payIfUnpaid("paid"));
        assertEquals(0, orders.cancelIfUnpaid("paid"));
        assertEquals(OrderStatus.PAID, orders.find("paid").orElseThrow().status());
    }

    @Test
    void cancelledOrderCannotTransitionBackToPaid() {
        orders.create("cancelled");
        assertEquals(1, orders.cancelIfUnpaid("cancelled"));
        assertEquals(0, orders.payIfUnpaid("cancelled"));
        assertEquals(OrderStatus.CANCELLED, orders.find("cancelled").orElseThrow().status());
    }

    @Test
    void concurrentPaymentAndCancellationHaveExactlyOneWinner() throws Exception {
        orders.create("race");
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Integer> payment = pool.submit(() -> {
                ready.countDown();
                start.await();
                return orders.payIfUnpaid("race");
            });
            Future<Integer> cancellation = pool.submit(() -> {
                ready.countDown();
                start.await();
                return orders.cancelIfUnpaid("race");
            });
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            int paid = payment.get(5, TimeUnit.SECONDS);
            int cancelled = cancellation.get(5, TimeUnit.SECONDS);
            assertEquals(1, paid + cancelled);
            assertEquals(paid == 1 ? OrderStatus.PAID : OrderStatus.CANCELLED,
                    orders.find("race").orElseThrow().status());
        } finally {
            start.countDown();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}

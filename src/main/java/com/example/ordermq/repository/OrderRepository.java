package com.example.ordermq.repository;

import com.example.ordermq.model.LabOrder;
import com.example.ordermq.model.OrderStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.util.Assert;

import java.util.List;
import java.util.Optional;

@Repository
public class OrderRepository {
    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public LabOrder create(String orderId) {
        Assert.isTrue(orderId != null && orderId.matches("[A-Za-z0-9_-]{1,80}"),
                "orderId must contain 1 to 80 letters, digits, underscores or hyphens");
        jdbc.update("INSERT INTO lab_order VALUES (?, 'UNPAID', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
                orderId);
        return find(orderId).orElseThrow();
    }

    public Optional<LabOrder> find(String orderId) {
        List<LabOrder> rows = jdbc.query(
                "SELECT order_id, status, created_at, updated_at FROM lab_order WHERE order_id = ?",
                (row, index) -> new LabOrder(row.getString("order_id"),
                        OrderStatus.valueOf(row.getString("status")),
                        row.getTimestamp("created_at").toInstant(),
                        row.getTimestamp("updated_at").toInstant()), orderId);
        return rows.stream().findFirst();
    }

    public int payIfUnpaid(String orderId) {
        return jdbc.update("UPDATE lab_order SET status = 'PAID', updated_at = CURRENT_TIMESTAMP "
                + "WHERE order_id = ? AND status = 'UNPAID'", orderId);
    }

    public int cancelIfUnpaid(String orderId) {
        return jdbc.update("UPDATE lab_order SET status = 'CANCELLED', updated_at = CURRENT_TIMESTAMP "
                + "WHERE order_id = ? AND status = 'UNPAID'", orderId);
    }
}

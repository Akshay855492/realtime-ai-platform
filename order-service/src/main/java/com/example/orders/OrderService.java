package com.example.orders;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {
    private final JdbcTemplate jdbc;

    public OrderService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // The same key never creates a second order
    @Transactional
    public Map<String, Object> create(String key, long customerId, BigDecimal amount) {
        jdbc.update("INSERT INTO orders (customer_id, amount, status, idempotency_key) "
                + "VALUES (?, ?, 'CREATED', ?) ON CONFLICT (idempotency_key) DO NOTHING",
                customerId, amount, key);
        return jdbc.queryForMap(
                "SELECT id, customer_id, amount, status FROM orders WHERE idempotency_key = ?", key);
    }

    @Transactional
    public Map<String, Object> pay(long id) {
        int changed = jdbc.update(
                "UPDATE orders SET status = 'PAID' WHERE id = ? AND status = 'CREATED'", id);
        if (changed == 1) {
            jdbc.update("INSERT INTO payments (order_id) VALUES (?)", id);
            return find(id);
        }
        return requireStatus(id, "PAID");
    }

    @Transactional
    public Map<String, Object> cancel(long id) {
        int changed = jdbc.update(
                "UPDATE orders SET status = 'CANCELLED' WHERE id = ? AND status = 'CREATED'", id);
        return changed == 1 ? find(id) : requireStatus(id, "CANCELLED");
    }

    private Map<String, Object> requireStatus(long id, String expected) {
        Map<String, Object> order = find(id);
        if (!expected.equals(order.get("status"))) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Order is " + order.get("status"));
        }
        return order;
    }

    private Map<String, Object> find(long id) {
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT id, customer_id, amount, status FROM orders WHERE id = ?", id);
        if (rows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found");
        }
        return rows.get(0);
    }
}

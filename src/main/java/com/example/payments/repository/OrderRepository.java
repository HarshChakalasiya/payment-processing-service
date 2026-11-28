package com.example.payments.repository;

import com.example.payments.dto.OrderRequest;
import com.example.payments.model.OrderRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderRepository {
    private final JdbcTemplate jdbc;
    public OrderRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public OrderRecord create(OrderRequest request) {
        var order = new OrderRecord(UUID.randomUUID(), request.amount(), request.currency());
        jdbc.update("INSERT INTO customer_order(id, amount, currency) VALUES (?, ?, ?)",
                order.id(), order.amount(), order.currency());
        return order;
    }

    public Optional<OrderRecord> find(UUID id) {
        return jdbc.query("SELECT id, amount, currency FROM customer_order WHERE id = ?",
                (rs, i) -> new OrderRecord(rs.getObject("id", UUID.class), rs.getBigDecimal("amount"), rs.getString("currency")), id)
                .stream().findFirst();
    }
}

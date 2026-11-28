package com.example.payments.repository;

import com.example.payments.dto.PaymentEvent;
import com.example.payments.model.PaymentTransaction;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.UUID;

@Repository
public class PaymentRepository {
    private final JdbcTemplate jdbc;
    public PaymentRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public PaymentTransaction insert(PaymentEvent event) {
        var transaction = new PaymentTransaction(UUID.randomUUID(), event.eventId(), event.paymentId(),
                event.orderId(), event.amount(), event.currency());
        jdbc.update("""
                INSERT INTO payment_transaction(id, event_id, payment_id, order_id, amount, currency)
                VALUES (?, ?, ?, ?, ?, ?)
                """, transaction.id(), transaction.eventId(), transaction.paymentId(), transaction.orderId(),
                transaction.amount(), transaction.currency());
        return transaction;
    }

    public List<PaymentTransaction> findByOrder(UUID orderId) {
        return jdbc.query("""
                SELECT id, event_id, payment_id, order_id, amount, currency FROM payment_transaction
                WHERE order_id = ? ORDER BY processed_at, id
                """, (rs, i) -> new PaymentTransaction(rs.getObject("id", UUID.class),
                rs.getObject("event_id", UUID.class), rs.getObject("payment_id", UUID.class),
                rs.getObject("order_id", UUID.class), rs.getBigDecimal("amount"), rs.getString("currency")), orderId);
    }
}

package com.example.payments.repository;

import com.example.payments.dto.PaymentEvent;
import com.example.payments.model.PaymentTransaction;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class PaymentRepository {
    private static final RowMapper<PaymentTransaction> ROW_MAPPER = (rs, i) -> new PaymentTransaction(
            rs.getObject("id", UUID.class),
            rs.getObject("event_id", UUID.class),
            rs.getObject("payment_id", UUID.class),
            rs.getObject("order_id", UUID.class),
            rs.getBigDecimal("amount"),
            rs.getString("currency")
    );

    private final JdbcTemplate jdbc;
    public PaymentRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public PaymentTransaction insert(PaymentEvent event) {
        var candidateId = UUID.randomUUID();
        var inserted = jdbc.query("""
                INSERT INTO payment_transaction(id, event_id, payment_id, order_id, amount, currency)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (payment_id) DO NOTHING
                RETURNING id, event_id, payment_id, order_id, amount, currency
                """, ROW_MAPPER, candidateId, event.eventId(), event.paymentId(), event.orderId(),
                event.amount(), event.currency());
        if (!inserted.isEmpty()) {
            return inserted.getFirst();
        }
        return findByPaymentId(event.paymentId())
                .orElseThrow(() -> new EmptyResultDataAccessException(
                        "Expected existing payment_transaction for payment_id=" + event.paymentId(), 1));
    }

    public Optional<PaymentTransaction> findByPaymentId(UUID paymentId) {
        return jdbc.query("""
                SELECT id, event_id, payment_id, order_id, amount, currency
                FROM payment_transaction
                WHERE payment_id = ?
                """, ROW_MAPPER, paymentId).stream().findFirst();
    }

    public List<PaymentTransaction> findByOrder(UUID orderId) {
        return jdbc.query("""
                SELECT id, event_id, payment_id, order_id, amount, currency FROM payment_transaction
                WHERE order_id = ? ORDER BY processed_at, id
                """, ROW_MAPPER, orderId);
    }
}

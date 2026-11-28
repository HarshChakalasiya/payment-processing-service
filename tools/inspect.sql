SELECT event_id, payment_id, order_id, COUNT(*) AS row_count, SUM(amount) AS total_amount
FROM payment_transaction
GROUP BY event_id, payment_id, order_id
ORDER BY row_count DESC, event_id;

SELECT COUNT(*) AS transaction_rows, COUNT(DISTINCT event_id) AS distinct_events,
       COUNT(DISTINCT payment_id) AS distinct_payments
FROM payment_transaction;

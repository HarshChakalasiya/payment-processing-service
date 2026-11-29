DO $$
DECLARE
    duplicate_groups BIGINT;
BEGIN
    SELECT COUNT(*) INTO duplicate_groups
    FROM (
        SELECT 1
        FROM payment_transaction
        GROUP BY payment_id
        HAVING COUNT(*) > 1
    ) duplicates;

    IF duplicate_groups > 0 THEN
        RAISE EXCEPTION 'Cannot apply uq_payment_transaction_payment_id: % duplicate payment_id group(s) already exist in payment_transaction and require manual reconciliation.', duplicate_groups;
    END IF;
END $$;

ALTER TABLE payment_transaction
    ADD CONSTRAINT uq_payment_transaction_payment_id UNIQUE (payment_id);

DROP INDEX IF EXISTS idx_payment_business;

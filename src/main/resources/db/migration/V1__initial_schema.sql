CREATE TABLE customer_order (
    id UUID PRIMARY KEY,
    amount NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE payment_transaction (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL,
    payment_id UUID NOT NULL,
    order_id UUID NOT NULL REFERENCES customer_order(id),
    amount NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_payment_order ON payment_transaction(order_id);
CREATE INDEX idx_payment_event ON payment_transaction(event_id);
CREATE INDEX idx_payment_business ON payment_transaction(payment_id);

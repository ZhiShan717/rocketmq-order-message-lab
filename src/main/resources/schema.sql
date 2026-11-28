CREATE TABLE lab_order (
    order_id VARCHAR(80) PRIMARY KEY,
    status VARCHAR(12) NOT NULL CHECK (status IN ('UNPAID', 'PAID', 'CANCELLED')),
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

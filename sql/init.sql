CREATE TABLE IF NOT EXISTS predictions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    transaction_id BIGINT,
    amount DOUBLE,
    hour INT,
    distance_km DOUBLE,
    is_foreign INT,
    is_fraud INT,
    prediction INT,
    fraud_probability DOUBLE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS anomalies (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR(255) NOT NULL,
    timestamp TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    ip_address VARCHAR(255),
    anomaly_type VARCHAR(50) NOT NULL,
    detection_time TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_user_id ON anomalies(user_id);
-- CREATE INDEX IF NOT EXISTS idx_anomaly_type ON anomalies(anomaly_type);
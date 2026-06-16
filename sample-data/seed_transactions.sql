CREATE TABLE IF NOT EXISTS transactions (
    id BIGSERIAL PRIMARY KEY,
    user_id INTEGER NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(20) DEFAULT 'completed',
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO transactions (user_id, amount, currency, status, metadata, created_at)
SELECT
    (random() * 1000)::int + 1 AS user_id,
    (random() * 10000)::numeric(12, 2) AS amount,
    (ARRAY['USD', 'EUR', 'GBP', 'VND'])[floor(random() * 4 + 1)] AS currency,
    (ARRAY['completed', 'pending', 'failed', 'refunded'])[floor(random() * 4 + 1)] AS status,
    jsonb_build_object(
        'source', (ARRAY['web', 'mobile', 'api'])[floor(random() * 3 + 1)],
        'risk_score', (random() * 100)::int
    ) AS metadata,
    NOW() - (random() * INTERVAL '90 days') AS created_at
FROM generate_series(1, 50000);

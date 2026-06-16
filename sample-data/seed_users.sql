CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    country VARCHAR(2) DEFAULT 'VN',
    status VARCHAR(20) DEFAULT 'active',
    is_deleted BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO users (name, email, country, status, created_at)
SELECT
    'User_' || gs AS name,
    'user_' || gs || '@example.com' AS email,
    (ARRAY['VN', 'US', 'DE', 'JP'])[floor(random() * 4 + 1)] AS country,
    (ARRAY['active', 'active', 'active', 'inactive'])[floor(random() * 4 + 1)] AS status,
    NOW() - (random() * INTERVAL '60 days') AS created_at
FROM generate_series(1, 10000);

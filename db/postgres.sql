CREATE TABLE IF NOT EXISTS api_keys (
    id           text PRIMARY KEY,
    secret_hash  text        NOT NULL,          -- HMAC-SHA256(secret, server pepper); the secret is never stored
    tenant       text        NOT NULL,
    tier         text        NOT NULL CHECK (tier IN ('free', 'pro', 'internal')),
    scopes       text[]      NOT NULL DEFAULT '{infer}',
    revoked      boolean     NOT NULL DEFAULT false,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS api_keys_tenant ON api_keys (tenant);

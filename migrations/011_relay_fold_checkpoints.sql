-- Complete, versioned relay accumulator checkpoints for rolling bronze pruning.

CREATE TABLE IF NOT EXISTS relay_fold_checkpoints (
    cursor_name TEXT NOT NULL,
    adapter_id TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    state_version INT NOT NULL,
    config_fingerprint TEXT NOT NULL,
    state_json BYTEA NOT NULL,
    state_checksum TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (cursor_name, adapter_id, ledger),
    CONSTRAINT relay_fold_checkpoints_ledger CHECK (ledger > 0),
    CONSTRAINT relay_fold_checkpoints_version CHECK (state_version > 0)
);

CREATE INDEX IF NOT EXISTS idx_relay_fold_checkpoints_latest
    ON relay_fold_checkpoints (cursor_name, ledger DESC);

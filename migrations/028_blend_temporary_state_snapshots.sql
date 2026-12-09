-- 028 blend_auction_snapshots + blend_queued_reserve_snapshots -- temporary-state
-- lifecycle history (relay#97, relay#98).
--
-- lidapters surfaces pool temporary storage as per-ledger transitions
-- (bindings.TemporaryStateChange, projected to AuctionLifecycle /
-- QueuedReserveLifecycle): auctions (Auction(AuctionKey) entries — relay#97)
-- and queued reserves (ResInit time-locked parameter changes — relay#98).
-- Unlike emission snapshots, DISAPPEARANCE is itself the signal for temporary
-- storage, so history is change-only active/inactive rows: active=true carries
-- the payload, active=false carries stable identity with NULL payloads
-- (not-live is recorded, never a fabricated outcome — a lone removed entry
-- cannot distinguish filled vs deleted, or executed vs cancelled).
--
-- Each _current view picks the latest row per identity and then filters
-- active, so the removal ledger immediately drops the key from the current
-- surface while history retains the inactive transition; a restore after a
-- removal is a new active row and the key returns.
--
-- Change-only like every sibling snapshot table: a key gets a new row only
-- when active or its payload differs from its latest earlier row. Canonical
-- JSON: lot/bid stay adapter-sorted by asset, the queued config carries only
-- fields present on-chain (absent fields absent, never zero-filled), and
-- inactive rows use SQL NULL payloads, not '{}' or zero.
--
-- Idempotent (CREATE ... IF NOT EXISTS) to match the glob+sort+Exec runner.

CREATE TABLE IF NOT EXISTS blend_auction_snapshots (
    observed_at       TIMESTAMPTZ     NOT NULL,
    protocol          TEXT            NOT NULL,
    contract          TEXT            NOT NULL,  -- the pool running the auction
    user_address      TEXT            NOT NULL,  -- the address whose assets are auctioned
    auction_type      TEXT            NOT NULL,  -- user_liquidation | bad_debt | interest
    active            BOOLEAN         NOT NULL,
    block             BIGINT,                    -- dutch-decay start block; NULL when inactive
    lot               JSONB,                     -- canonical per-asset lot; NULL when inactive
    bid               JSONB,                     -- canonical per-asset bid; NULL when inactive
    metadata          JSONB,
    ledger            BIGINT          NOT NULL,
    PRIMARY KEY (protocol, contract, user_address, auction_type, ledger)
);

CREATE INDEX IF NOT EXISTS idx_blend_auction_snapshots_lookup
    ON blend_auction_snapshots (protocol, contract, user_address, auction_type, ledger DESC);

CREATE INDEX IF NOT EXISTS idx_blend_auction_snapshots_pool
    ON blend_auction_snapshots (protocol, contract, ledger DESC);

CREATE OR REPLACE VIEW blend_auction_snapshots_current AS
SELECT protocol, contract, user_address, auction_type, block, lot, bid, metadata, ledger, observed_at
FROM (
    SELECT DISTINCT ON (protocol, contract, user_address, auction_type)
        protocol, contract, user_address, auction_type, active, block, lot, bid, metadata, ledger, observed_at
    FROM blend_auction_snapshots
    ORDER BY protocol, contract, user_address, auction_type, ledger DESC
) latest
WHERE active;

CREATE TABLE IF NOT EXISTS blend_queued_reserve_snapshots (
    observed_at       TIMESTAMPTZ     NOT NULL,
    protocol          TEXT            NOT NULL,
    contract          TEXT            NOT NULL,  -- the pool
    asset_id          TEXT            NOT NULL,
    active            BOOLEAN         NOT NULL,
    unlock_time_raw   NUMERIC(40, 0),            -- unix seconds, raw; NULL when inactive
    unlock_time       TIMESTAMPTZ,               -- NULL when inactive or unparsable
    new_config        JSONB,                     -- only fields present on-chain; NULL when inactive
    metadata          JSONB,
    ledger            BIGINT          NOT NULL,
    PRIMARY KEY (protocol, contract, asset_id, ledger)
);

CREATE INDEX IF NOT EXISTS idx_blend_queued_reserve_snapshots_lookup
    ON blend_queued_reserve_snapshots (protocol, contract, asset_id, ledger DESC);

CREATE INDEX IF NOT EXISTS idx_blend_queued_reserve_snapshots_pool
    ON blend_queued_reserve_snapshots (protocol, contract, ledger DESC);

CREATE OR REPLACE VIEW blend_queued_reserve_snapshots_current AS
SELECT protocol, contract, asset_id, unlock_time_raw, unlock_time, new_config, metadata, ledger, observed_at
FROM (
    SELECT DISTINCT ON (protocol, contract, asset_id)
        protocol, contract, asset_id, active, unlock_time_raw, unlock_time, new_config, metadata, ledger, observed_at
    FROM blend_queued_reserve_snapshots
    ORDER BY protocol, contract, asset_id, ledger DESC
) latest
WHERE active;

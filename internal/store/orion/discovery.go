package orion

import (
	"context"
	"time"
)

// DiscoveredContractWrite is one factory-deploy discovery to record in gold
// discovered_contracts. FirstSeenLedger is the DEPLOY ledger — the replay floor
// that captures the contract's own bootstrap Sets.
type DiscoveredContractWrite struct {
	ContractID      string
	Kind            string
	FirstSeenLedger int64
	Metadata        map[string]string
}

// UpsertDiscoveredContracts records factory-deploy discoveries and applies the
// ratification lifecycle in one transaction:
//
//	discovered -> the row is inserted live=false with first_seen_ledger = the
//	              deploy ledger; a re-discovery (reprojection / live redelivery)
//	              only widens the seen-ledger window and merges metadata.
//	ratified   -> live=true + ratified_by/ratified_at. autoRatify does it here
//	              (testnet); otherwise a human runs the UPDATE (mainnet).
//	live       -> the contract resolver serves live=true rows to the fold.
//
// The upsert never downgrades: an already-ratified row stays live and keeps its
// original ratified_by/ratified_at on re-discovery.
func (s *Store) UpsertDiscoveredContracts(ctx context.Context, protocol string, writes []DiscoveredContractWrite, autoRatify bool) error {
	if len(writes) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	ids := make([]string, 0, len(writes))
	for _, w := range writes {
		ids = append(ids, w.ContractID)
		if _, err := tx.Exec(ctx, `
			INSERT INTO discovered_contracts (
				contract_id, protocol, kind, first_seen_ledger, last_seen_ledger,
				live, metadata, updated_at
			) VALUES ($1, $2, $3, $4, $4, false, $5, now())
			ON CONFLICT (contract_id) DO UPDATE SET
				protocol = EXCLUDED.protocol,
				kind = EXCLUDED.kind,
				first_seen_ledger = LEAST(discovered_contracts.first_seen_ledger, EXCLUDED.first_seen_ledger),
				last_seen_ledger = GREATEST(discovered_contracts.last_seen_ledger, EXCLUDED.last_seen_ledger),
				metadata = discovered_contracts.metadata || EXCLUDED.metadata,
				updated_at = now()
		`, w.ContractID, protocol, w.Kind, w.FirstSeenLedger, mapJSON(w.Metadata)); err != nil {
			return err
		}
	}

	if autoRatify {
		if _, err := tx.Exec(ctx, `
			UPDATE discovered_contracts
			SET live = true, ratified_by = 'auto_ratify', ratified_at = $3, updated_at = now()
			WHERE protocol = $1 AND contract_id = ANY($2) AND live = false
		`, protocol, ids, time.Now().UTC()); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

// LoadLiveDiscoveredContracts returns the ratified (live=true) discovered
// contract IDs for one protocol — the set a cold-started relay re-registers as
// adapter-owned so their contract_data keeps reaching the fold.
func (s *Store) LoadLiveDiscoveredContracts(ctx context.Context, protocol string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT contract_id
		FROM discovered_contracts
		WHERE protocol = $1 AND live = true
		ORDER BY contract_id
	`, protocol)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var contractID string
		if err := rows.Scan(&contractID); err != nil {
			return nil, err
		}
		if contractID != "" {
			out = append(out, contractID)
		}
	}
	return out, rows.Err()
}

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

// UpsertDiscoveredContracts records factory-deploy discoveries. Every discovery
// lands live=false with no ratification stamp — the DISCOVERED state. It never
// flips live and never downgrades: a re-discovery (reprojection / live
// redelivery) only widens the seen-ledger window and merges metadata, and an
// already-ratified or operator-touched row keeps its live flag and audit stamp.
//
// The lifecycle is discovered -> ratified -> live: RatifyDiscoveredContracts
// (auto, once the admission floor holds) or a human UPDATE (mainnet) performs the
// ratification; the contract resolver serves only live=true rows to the fold.
func (s *Store) UpsertDiscoveredContracts(ctx context.Context, protocol string, writes []DiscoveredContractWrite) error {
	if len(writes) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	for _, w := range writes {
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

	return tx.Commit(ctx)
}

// RatifyDiscoveredContracts is the auto-ratification transition: it flips
// still-pending discoveries (live=false AND never ratified) to live and stamps
// the audit columns. It returns the contract IDs it actually flipped.
//
// The `ratified_by IS NULL` guard is load-bearing: a row an operator has
// demoted (live=false with its ratification audit kept — the incident
// mitigation shape) is NEVER auto-re-ratified; only a human puts it back.
func (s *Store) RatifyDiscoveredContracts(ctx context.Context, protocol string, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		UPDATE discovered_contracts
		SET live = true, ratified_by = 'auto_ratify', ratified_at = $3, updated_at = now()
		WHERE protocol = $1 AND contract_id = ANY($2)
		  AND live = false AND ratified_by IS NULL
		RETURNING contract_id
	`, protocol, ids, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var flipped []string
	for rows.Next() {
		var contractID string
		if err := rows.Scan(&contractID); err != nil {
			return nil, err
		}
		flipped = append(flipped, contractID)
	}
	return flipped, rows.Err()
}

// LoadLiveDiscoveredContracts returns the ratified (live=true) discovered
// contract IDs for one protocol — the set a cold-started relay re-registers as
// adapter-owned so their contract_data keeps reaching the fold.
func (s *Store) LoadLiveDiscoveredContracts(ctx context.Context, protocol string) ([]string, error) {
	return s.discoveredContractIDs(ctx, `
		SELECT contract_id
		FROM discovered_contracts
		WHERE protocol = $1 AND live = true
		ORDER BY contract_id
	`, protocol)
}

// LoadAutoRatifiedDiscoveredContracts returns the live discovered contracts
// that auto_ratify ratified (ratified_by = 'auto_ratify'): live, but never
// reviewed by an operator. A restart keeps them excludable.
func (s *Store) LoadAutoRatifiedDiscoveredContracts(ctx context.Context, protocol string) ([]string, error) {
	return s.discoveredContractIDs(ctx, `
		SELECT contract_id
		FROM discovered_contracts
		WHERE protocol = $1 AND live = true AND ratified_by = 'auto_ratify'
		ORDER BY contract_id
	`, protocol)
}

// LoadPendingDiscoveredContracts returns the discovered-but-never-ratified
// contract IDs (live=false, ratified_by IS NULL) — the auto-ratify work-list a
// cold-started relay re-seeds so the admission floor keeps being re-evaluated as
// the missing piece (an oracle curation, a late config Set) arrives.
// Operator-demoted rows (live=false with a ratification stamp) are excluded.
func (s *Store) LoadPendingDiscoveredContracts(ctx context.Context, protocol string) ([]string, error) {
	return s.discoveredContractIDs(ctx, `
		SELECT contract_id
		FROM discovered_contracts
		WHERE protocol = $1 AND live = false AND ratified_by IS NULL
		ORDER BY contract_id
	`, protocol)
}

func (s *Store) discoveredContractIDs(ctx context.Context, query string, protocol string) ([]string, error) {
	rows, err := s.pool.Query(ctx, query, protocol)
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

package orion

// blend_positions_current maintenance -- the current-state twin of the
// append-only blend_position_snapshots history (spec: split current from
// history). Each (address, protocol, contract, asset_id, position_type) row is
// replaced ATOMICALLY, in the same transaction as everything else this
// ledger writes: an "upsert" row (the position still resolves this ledger,
// possibly archived/TTL-lapsed but still on-chain owned) or a "close" row (a
// genuine on-chain removal, synthesized by the relay's dirty-mode emission as
// a zero-amount Position carrying metadata["status"]="closed" -- see
// internal/relay/emission.go's tombstonesForRemovals). Never both for the
// same key in the same write: a Position is either a live upsert or a
// tombstone, one or the other.

import (
	"context"
	"fmt"
	"strconv"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/blend/contracts"
	"github.com/jackc/pgx/v5"
)

// LoadActivePositions returns the key of every status='active' row in
// blend_positions_current for the protocol — a diff-basis key list, not a
// valuation: only the identity 4-tuple (address, contract, asset_id,
// position_type) is populated; amounts stay zero-value. The relay's
// seedPriorPositions hydrates the in-memory prior-state accumulator from this
// on cold start / crash-resume so the first live fold's tombstone diff sees
// the positions a previous process left active in gold — without it a full
// exit on the first dirty ledger after a restart produces no tombstone and
// the position ghosts in gold forever.
func (s *Store) LoadActivePositions(ctx context.Context, protocol string) ([]bindings.Position, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT address, contract, asset_id, position_type::text
		FROM blend_positions_current
		WHERE protocol = $1 AND status = 'active'`, protocol)
	if err != nil {
		return nil, fmt.Errorf("load active positions %s: %w", protocol, err)
	}
	defer rows.Close()
	var out []bindings.Position
	for rows.Next() {
		var p bindings.Position
		var positionType string
		if err := rows.Scan(&p.Address, &p.ContractID, &p.AssetID, &positionType); err != nil {
			return nil, fmt.Errorf("scan active position %s: %w", protocol, err)
		}
		p.PositionType = contracts.PositionType(positionType)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active positions %s: %w", protocol, err)
	}
	return out, nil
}

// LoadActivePositionsForPairs is LoadActivePositions scoped to specific
// (address, pool contract) pairs — the tombstone diff's gold fallback for
// dirty pairs never seen this process lifetime (relay GoldActivePositionsFetcher).
// Same key-only contract: identity 4-tuple populated, amounts zero-value.
func (s *Store) LoadActivePositionsForPairs(ctx context.Context, protocol string, pairs [][2]string) ([]bindings.Position, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	addresses := make([]string, len(pairs))
	poolContracts := make([]string, len(pairs))
	for i, pair := range pairs {
		addresses[i] = pair[0]
		poolContracts[i] = pair[1]
	}
	rows, err := s.pool.Query(ctx, `
		SELECT address, contract, asset_id, position_type::text
		FROM blend_positions_current
		WHERE protocol = $1 AND status = 'active'
		  AND (address, contract) IN (SELECT * FROM unnest($2::text[], $3::text[]))`,
		protocol, addresses, poolContracts)
	if err != nil {
		return nil, fmt.Errorf("load active positions for pairs %s: %w", protocol, err)
	}
	defer rows.Close()
	var out []bindings.Position
	for rows.Next() {
		var p bindings.Position
		var positionType string
		if err := rows.Scan(&p.Address, &p.ContractID, &p.AssetID, &positionType); err != nil {
			return nil, fmt.Errorf("scan active position %s: %w", protocol, err)
		}
		p.PositionType = contracts.PositionType(positionType)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active positions for pairs %s: %w", protocol, err)
	}
	return out, nil
}

// applyPositionsCurrent replaces blend_positions_current's rows for exactly
// the (address, contract, asset_id, position_type) keys this write's Positions
// touched -- O(len(positions)), matching the dirty-set emission's cost, not
// O(all users). A position whose Metadata["status"] is "closed" (the
// tombstone marker emitDirtyPositions stamps) closes the current row and
// records closed_at_ledger; every other position is an active upsert whose
// archived flag comes from Metadata["archived"] (annotateArchived).
func applyPositionsCurrent(ctx context.Context, tx pgx.Tx, protocol string, positions []bindings.Position) error {
	for _, p := range positions {
		ledger := p.LedgerSeq
		if p.Metadata["status"] == "closed" {
			closedAtLedger := ledger
			if raw := p.Metadata["closed_at_ledger"]; raw != "" {
				if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil {
					closedAtLedger = parsed
				}
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO blend_positions_current (
					address, protocol, contract, asset_id, position_type,
					share_amount, asset_amount, usd_value, apy,
					status, archived, closed_at_ledger, ledger, metadata, updated_at
				) VALUES (
					$1, $2, $3, $4, $5::position_type,
					0, 0, 0, NULL,
					'closed', FALSE, $6, $7, $8, now()
				)
				ON CONFLICT (address, protocol, contract, asset_id, position_type) DO UPDATE SET
					share_amount = 0,
					asset_amount = 0,
					usd_value = 0,
					apy = NULL,
					status = 'closed',
					archived = FALSE,
					closed_at_ledger = EXCLUDED.closed_at_ledger,
					ledger = EXCLUDED.ledger,
					metadata = EXCLUDED.metadata,
					updated_at = now()
				WHERE blend_positions_current.ledger <= EXCLUDED.ledger
			`, p.Address, protocol, p.ContractID, p.AssetID, normalizePositionType(string(p.PositionType)),
				closedAtLedger, ledger, mapJSON(p.Metadata)); err != nil {
				return err
			}
			continue
		}

		archived := p.Metadata["archived"] == "true"
		if _, err := tx.Exec(ctx, `
			INSERT INTO blend_positions_current (
				address, protocol, contract, asset_id, position_type,
				share_amount, asset_amount, usd_value, apy,
				status, archived, closed_at_ledger, ledger, metadata, updated_at
			) VALUES (
				$1, $2, $3, $4, $5::position_type,
				NULLIF($6,'')::numeric, NULLIF($7,'')::numeric, NULLIF($8,'')::numeric, NULLIF($9,'')::numeric,
				'active', $10, NULL, $11, $12, now()
			)
			ON CONFLICT (address, protocol, contract, asset_id, position_type) DO UPDATE SET
				share_amount = EXCLUDED.share_amount,
				asset_amount = EXCLUDED.asset_amount,
				usd_value = EXCLUDED.usd_value,
				apy = EXCLUDED.apy,
				status = 'active',
				archived = EXCLUDED.archived,
				closed_at_ledger = NULL,
				ledger = EXCLUDED.ledger,
				metadata = EXCLUDED.metadata,
				updated_at = now()
			WHERE blend_positions_current.ledger <= EXCLUDED.ledger
		`, p.Address, protocol, p.ContractID, p.AssetID, normalizePositionType(string(p.PositionType)),
			p.ShareAmount, p.AssetAmount, p.USDValue, p.APY, archived, ledger, mapJSON(p.Metadata)); err != nil {
			return err
		}
	}
	return nil
}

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
	"strconv"

	"github.com/daccred/lidapters/bindings"
	"github.com/jackc/pgx/v5"
)

// ActivePositionRow is the minimal shape of a blend_positions_current active
// row needed by the relay's restart-safe tombstone diff (see
// internal/relay/emission.go's tombstonesForDroppedKeys): previousState is
// the live process's own in-memory fold accumulator and is never hydrated on
// cold start, so a dirty (address, pool) pair whose last on-chain touch
// predates this process's boot has no entry there even if it is still active
// in gold. ActiveCurrentPositions below is the fallback diff basis for
// exactly that case.
type ActivePositionRow struct {
	Address      string
	ContractID   string
	AssetID      string
	PositionType string
}

// ActiveCurrentPositions returns every active blend_positions_current row for
// the given (address, contract) pairs. Used as the restart-safe fallback
// diff basis when the relay's in-memory previousState has no entry for a
// dirty pair — O(dirty pairs missing from previousState) per ledger, not
// O(all users).
func (s *Store) ActiveCurrentPositions(ctx context.Context, protocol string, pairs [][2]string) ([]ActivePositionRow, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	addresses := make([]string, len(pairs))
	contractIDs := make([]string, len(pairs))
	for i, p := range pairs {
		addresses[i] = p[0]
		contractIDs[i] = p[1]
	}
	rows, err := s.pool.Query(ctx, `
		SELECT bpc.address, bpc.contract, bpc.asset_id, bpc.position_type::text
		FROM blend_positions_current bpc
		JOIN (SELECT unnest($2::text[]) AS address, unnest($3::text[]) AS contract) pairs
			ON bpc.address = pairs.address AND bpc.contract = pairs.contract
		WHERE bpc.protocol = $1 AND bpc.status = 'active'
	`, protocol, addresses, contractIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ActivePositionRow
	for rows.Next() {
		var r ActivePositionRow
		if err := rows.Scan(&r.Address, &r.ContractID, &r.AssetID, &r.PositionType); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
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

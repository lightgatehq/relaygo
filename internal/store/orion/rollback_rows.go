package orion

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// RollbackRows are rows a fold wrote for an excluded contract at or past the
// ledger it was excluded from, in one table.
type RollbackRows struct {
	Table        string
	Contract     string
	ExcludedFrom int64
	First, Last  int64
	Count        int64
}

func (r RollbackRows) String() string {
	return fmt.Sprintf("%s %d rows of %s at ledgers %d..%d (excluded from %d)",
		r.Table, r.Count, r.Contract, r.First, r.Last, r.ExcludedFrom)
}

// rollbackTable is a gold table that carries a pool's rows: its ledger
// column, and its hypertable time column ("" when it is a plain table).
type rollbackTable struct{ name, ledger, time string }

// blendRollbackTables are the Blend tables the relay writes a pool's rows to.
// position_summary_snapshots is per wallet, not per pool, and names no
// contract; it is not one of them.
var blendRollbackTables = []rollbackTable{
	{"blend_position_snapshots", "ledger", "time"},
	{"blend_activities", "ledger", "timestamp"},
	{"blend_reserve_snapshots", "ledger", ""},
	{"blend_reserve_emission_snapshots", "ledger", ""},
	{"blend_user_emission_snapshots", "ledger", ""},
	{"blend_backstop_snapshots", "ledger", ""},
	{"blend_positions_current", "ledger", ""},
	{"blend_position_entries", "last_write_ledger", ""},
}

// RollbackRows finds rows of protocol's excluded contracts at or past their
// exclusion ledger. The relay never writes such a row (an exclusion takes
// effect at its ledger, before that ledger's writes); only an image that
// ignores exclusions does (a rollback to generation 0). Only Blend has pool
// tables in this relay's gold; any other protocol reads nothing.
//
// Bounded, on existing indexes: no exclusion reads nothing. Else, per
// exclusion, a time floor (the contract's newest position snapshot below the
// exclusion ledger; close times rise with the ledger), then one EXISTS per
// table: a hypertable bounded by the floor on its time dimension, its
// compressed chunks read through their (protocol, contract) segment index;
// a plain table through its (protocol, contract, ...) index. A count only on
// a hit.
func (s *Store) RollbackRows(ctx context.Context, protocol string) ([]RollbackRows, error) {
	if protocol != "blend" {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT contract_id, ledger FROM (
			SELECT DISTINCT ON (entity_key) entity_key, contract_id, ledger, removed
			FROM relay_contract_exclusions WHERE protocol = $1
			ORDER BY entity_key, ledger DESC) latest
		WHERE NOT removed ORDER BY contract_id`, protocol)
	if err != nil {
		return nil, fmt.Errorf("rollback rows %s: exclusions: %w", protocol, err)
	}
	type exclusion struct {
		contract string
		ledger   int64
	}
	var excl []exclusion
	for rows.Next() {
		var e exclusion
		if err := rows.Scan(&e.contract, &e.ledger); err != nil {
			rows.Close()
			return nil, err
		}
		excl = append(excl, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var out []RollbackRows
	for _, e := range excl {
		floor := time.Unix(0, 0).UTC()
		var at time.Time
		err := s.pool.QueryRow(ctx, `SELECT time FROM blend_position_snapshots
			WHERE protocol = $1 AND contract = $2 AND ledger < $3 ORDER BY time DESC LIMIT 1`,
			protocol, e.contract, e.ledger).Scan(&at)
		switch {
		case err == nil:
			floor = at
		case !errors.Is(err, pgx.ErrNoRows):
			return nil, fmt.Errorf("rollback rows %s: floor: %w", protocol, err)
		}
		for _, t := range blendRollbackTables {
			where := fmt.Sprintf("protocol = $1 AND contract = $2 AND %s >= $3", t.ledger)
			args := []any{protocol, e.contract, e.ledger}
			if t.time != "" {
				where += fmt.Sprintf(" AND %s >= $4", t.time)
				args = append(args, floor)
			}
			var hit bool
			if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+t.name+` WHERE `+where+`)`, args...).Scan(&hit); err != nil {
				return nil, fmt.Errorf("rollback rows %s: probe %s: %w", protocol, t.name, err)
			}
			if !hit {
				continue
			}
			r := RollbackRows{Table: t.name, Contract: e.contract, ExcludedFrom: e.ledger}
			q := fmt.Sprintf(`SELECT count(*), min(%[1]s), max(%[1]s) FROM %[2]s WHERE %[3]s`, t.ledger, t.name, where)
			if err := s.pool.QueryRow(ctx, q, args...).Scan(&r.Count, &r.First, &r.Last); err != nil {
				return nil, fmt.Errorf("rollback rows %s: count %s: %w", protocol, t.name, err)
			}
			out = append(out, r)
		}
	}
	return out, nil
}

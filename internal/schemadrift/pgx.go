package schemadrift

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Pool adapts a pgxpool.Pool to Querier. Go will not treat the pool's concrete
// pgx.Rows return as the interface's Rows, so the adapter is explicit rather
// than the pool satisfying Querier directly.
type Pool struct{ *pgxpool.Pool }

func (p Pool) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	rows, err := p.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

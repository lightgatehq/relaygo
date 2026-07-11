package db

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

type AdvisoryLock struct {
	conn *pgxpool.Conn
	key  string
}

func RelayCursorLockKey(cursorName string) string {
	return "lightgate-relay-cursor:" + strings.TrimSpace(cursorName)
}

func (r *Repository) TryRelayCursorLock(ctx context.Context, cursorName string) (*AdvisoryLock, bool, error) {
	key := RelayCursorLockKey(cursorName)
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return nil, false, err
	}
	var acquired bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext($1)::bigint)`, key).Scan(&acquired); err != nil {
		conn.Release()
		return nil, false, err
	}
	if !acquired {
		conn.Release()
		return nil, false, nil
	}
	return &AdvisoryLock{conn: conn, key: key}, true, nil
}

func (l *AdvisoryLock) Release(ctx context.Context) error {
	if l == nil || l.conn == nil {
		return nil
	}
	defer l.conn.Release()
	var released bool
	if err := l.conn.QueryRow(ctx, `SELECT pg_advisory_unlock(hashtext($1)::bigint)`, l.key).Scan(&released); err != nil {
		return err
	}
	if !released {
		return fmt.Errorf("advisory lock %q was not held", l.key)
	}
	l.conn = nil
	return nil
}

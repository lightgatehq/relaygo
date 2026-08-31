package db

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// AdvisoryLock is a held Postgres session advisory lock. It pins the pgx
// connection it was acquired on — releasing the connection releases the
// lock, so Release must be called on the same AdvisoryLock.
type AdvisoryLock struct {
	conn *pgxpool.Conn
	key  string
}

// RelayCursorLockKey derives the advisory-lock key for a relay cursor name;
// exported so operators can compute the key when inspecting pg_locks.
func RelayCursorLockKey(cursorName string) string {
	return "lightgate-relay-cursor:" + strings.TrimSpace(cursorName)
}

// TryRelayCursorLock attempts the single-writer lock for a relay cursor
// without blocking. False means another relay instance already folds this
// cursor — the caller must exit rather than double-write gold.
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

// Release unlocks and returns the pinned connection to the pool. It errors
// if the lock was not held, which would indicate the session died and the
// single-writer guarantee lapsed.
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

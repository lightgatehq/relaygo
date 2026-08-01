package relay

import (
	"context"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ContractResolver answers "is this contract tracked by the registration?"
// (static config set + ratified discoveries) and how many contracts that is.
// It is the seam that lets AdapterRegistration stay protocol-agnostic: each
// protocol supplies a resolver rather than the registration naming a concrete
// protocol type. BlendContractResolver below is the DB-backed implementation
// every protocol currently uses (it is protocol-parameterized — the Blend name
// records its origin, not a coupling).
type ContractResolver interface {
	Has(contractID string) bool
	Count() int
}

var _ ContractResolver = (*BlendContractResolver)(nil)

// BlendContractResolver answers contract-ownership queries from the union
// of the static config pins and the ratified rows of gold's
// discovered_contracts, refreshing the discovered set on a fixed interval
// so runtime-ratified pools start folding without a restart.
type BlendContractResolver struct {
	pool            *pgxpool.Pool
	protocol        string
	refreshInterval time.Duration
	staticIDs       map[string]struct{}

	mu         sync.RWMutex
	discovered map[string]struct{}
	loadedAt   time.Time
}

// NewBlendContractResolver builds a resolver over the gold pool for one
// protocol; staticIDs is cloned, so the caller's map stays untouched.
func NewBlendContractResolver(pool *pgxpool.Pool, protocol string, staticIDs map[string]struct{}, refreshInterval time.Duration) *BlendContractResolver {
	clonedStatic := make(map[string]struct{}, len(staticIDs))
	for contractID := range staticIDs {
		clonedStatic[contractID] = struct{}{}
	}
	return &BlendContractResolver{
		pool:            pool,
		protocol:        protocol,
		refreshInterval: refreshInterval,
		staticIDs:       clonedStatic,
		discovered:      map[string]struct{}{},
	}
}

// Has reports ownership: static pins answer immediately, the discovered
// set answers after an interval-gated refresh.
func (r *BlendContractResolver) Has(contractID string) bool {
	if contractID == "" {
		return false
	}
	if _, ok := r.staticIDs[contractID]; ok {
		return true
	}
	r.refreshIfNeeded()
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.discovered[contractID]
	return ok
}

// Count returns the size of the static-plus-discovered union.
func (r *BlendContractResolver) Count() int {
	r.refreshIfNeeded()
	r.mu.RLock()
	defer r.mu.RUnlock()
	seen := make(map[string]struct{}, len(r.staticIDs)+len(r.discovered))
	for contractID := range r.staticIDs {
		seen[contractID] = struct{}{}
	}
	for contractID := range r.discovered {
		seen[contractID] = struct{}{}
	}
	return len(seen)
}

func (r *BlendContractResolver) refreshIfNeeded() {
	if r.pool == nil {
		return
	}
	r.mu.RLock()
	loadedAt := r.loadedAt
	r.mu.RUnlock()
	if !loadedAt.IsZero() && time.Since(loadedAt) < r.refreshInterval {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.loadedAt.IsZero() && time.Since(r.loadedAt) < r.refreshInterval {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Only RATIFIED discoveries (live=true) reach the fold; a freshly discovered
	// contract sits at live=false until ratified (auto on testnet, human sign-off
	// on mainnet).
	rows, err := r.pool.Query(ctx, `
		SELECT contract_id
		FROM discovered_contracts
		WHERE protocol = $1 AND live = true
	`, r.protocol)
	if err != nil {
		return
	}
	defer rows.Close()

	next := make(map[string]struct{})
	for rows.Next() {
		var contractID string
		if err := rows.Scan(&contractID); err != nil {
			return
		}
		if contractID != "" {
			next[contractID] = struct{}{}
		}
	}
	if rows.Err() != nil {
		return
	}

	r.discovered = next
	r.loadedAt = time.Now().UTC()
}

package orion

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// reserveWithoutDecimals is the case the resolver exists for: an adapter that
// knows an asset is a reserve but carried no `asset_decimals` for it.
func reserveWithoutDecimals(assetID string) []bindings.Reserve {
	return []bindings.Reserve{{
		Protocol:   "blend",
		ContractID: "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD",
		AssetID:    assetID,
		LedgerSeq:  64166899,
		Metadata:   map[string]string{},
	}}
}

func upsertAssetsForTest(t *testing.T, pool *pgxpool.Pool, resolver TokenDecimalsResolver, reserves []bindings.Reserve) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := upsertAssets(ctx, tx, "blend", reserves, resolver); err != nil {
		t.Fatalf("upsertAssets: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// The end-to-end path the unit tests do not reach: a reserve arrives with no
// decimals, the resolver answers 18, and the row must land in the registry
// carrying 18.
//
// Mechanism and stake: this is the wiring between the refusal branch in
// upsertAssets and the resolver, and until now it was covered only by
// compilation. 18 is chosen deliberately — the old fabricated default was 7,
// so a regression that reinstates it fails here rather than silently
// mis-scaling every USD figure derived from this asset by 10^11.
//
// Reading a failure: decimals=7 means a default came back from somewhere; no
// row at all means the resolver is not being consulted on the unknown branch.
func TestUpsertAssetsRegistersResolvedDecimals(t *testing.T) {
	pool := newTestPool(t)
	stub := &stubResolver{answers: []struct {
		decimals int16
		err      error
	}{{18, nil}}}
	upsertAssetsForTest(t, pool, stub, reserveWithoutDecimals(testToken))

	var decimals int16
	var source *string
	err := pool.QueryRow(context.Background(),
		`SELECT decimals, metadata->>'asset_decimals_source' FROM assets WHERE contract_id = $1`,
		testToken).Scan(&decimals, &source)
	if err != nil {
		t.Fatalf("the resolved asset was not registered: %v", err)
	}
	if decimals != 18 {
		t.Fatalf("registered decimals = %d; want 18 (7 means a default came back)", decimals)
	}
	if source == nil || *source != "token_contract" {
		t.Fatalf("asset_decimals_source = %v; want token_contract", source)
	}
	if stub.calls != 1 {
		t.Fatalf("resolver called %d times; want 1", stub.calls)
	}
}

// The negative: with no resolver wired, and with one that cannot answer, the
// asset must stay OUT of the registry. Absent beats wrong for a value that
// scales money — a row appearing here at any scale is the bug this whole
// thread is about.
func TestUpsertAssetsLeavesUnresolvableAssetsUnregistered(t *testing.T) {
	failing := &stubResolver{answers: []struct {
		decimals int16
		err      error
	}{{0, errors.New("rpc unreachable")}}}

	for name, resolver := range map[string]TokenDecimalsResolver{
		"no resolver wired": nil,
		"resolver refuses":  failing,
	} {
		t.Run(name, func(t *testing.T) {
			pool := newTestPool(t)
			upsertAssetsForTest(t, pool, resolver, reserveWithoutDecimals(testToken))

			var count int
			if err := pool.QueryRow(context.Background(),
				`SELECT count(*) FROM assets WHERE contract_id = $1`, testToken).Scan(&count); err != nil {
				t.Fatalf("count assets: %v", err)
			}
			if count != 0 {
				t.Fatalf("asset was registered with unresolvable decimals; want no row")
			}
		})
	}
}

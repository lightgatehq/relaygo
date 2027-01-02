package orion

import (
	"context"
	"testing"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// yieldBloxAggregator is the mainnet oracle-aggregator a Blend V2 pool's
// PoolConfig names (relay.yaml `oracle_contracts`). It is a VIEW contract: it
// never writes a price on-ledger, so its rows in blend_oracle_config /
// blend_oracle_price are the fold's replay of its own price math over the
// Reflector feed rounds. Using the real address here keeps the fixture honest
// about which contract id a consumer actually joins on.
const yieldBloxAggregator = "CD74A3C54EKUVEGUC6WNTUPOTHB624WFKXN3IYTFJGX3EHXDXHCYMXXR"

func aggregatorOracleRec(ledger uint32) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.oracle", EntityKey: yieldBloxAggregator, Ledger: ledger,
		Payload: []byte(`{"decimals":7,"assets":[{"asset_id":"CASSET","index":0}]}`)}
}

func aggregatorPriceRec(ledger uint32, priceRaw string) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.oracle_price", EntityKey: yieldBloxAggregator + "|0", Ledger: ledger,
		Payload: []byte(`{"oracle_id":"` + yieldBloxAggregator + `","asset_index":0,"price_raw":"` + priceRaw + `"}`)}
}

func linkedPoolRec(ledger uint32, entityKey, oracle string) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.pool", EntityKey: entityKey, Ledger: ledger,
		Payload: []byte(`{"oracle":"` + oracle + `","backstop":"CBACKSTOP","status":"active","take_rate":"1000000","wasm_hash":"deadbeef"}`)}
}

// absentOraclePoolRec is the payload both engines write for a pool whose
// PoolConfig the fold has not seen (relay#153): the key is present and null,
// which gold's generated oracle_ref reads as SQL NULL — distinct from the empty string
// that every row written before the vocabulary carries.
func absentOraclePoolRec(ledger uint32, entityKey string) bindings.ConfigRecord {
	return bindings.ConfigRecord{Kind: "blend.pool", EntityKey: entityKey, Ledger: ledger,
		Payload: []byte(`{"oracle":null,"backstop":null,"status":"active","take_rate":"1000000","wasm_hash":"deadbeef"}`)}
}

// TestPoolOracleLink_ResolvesPriceAtLedger walks the join a price consumer
// actually makes: pool -> blend_pool_config.oracle_ref -> the aggregator's
// price rows at or before a ledger. relay#131 was filed because oracle_ref was
// an empty string on every serving-gold row, which made that join return
// nothing while the price rows themselves looked present. This pins both ends:
// a pool whose config names its oracle resolves a price, and a pool whose
// config names none resolves nothing rather than matching some other pool's
// oracle by accident.
func TestPoolOracleLink_ResolvesPriceAtLedger(t *testing.T) {
	store := configWriter(t)
	ctx := context.Background()

	persistConfig(t, store, 100,
		aggregatorOracleRec(100),
		aggregatorPriceRec(100, "12500000"),
		linkedPoolRec(100, "CPOOLLINKED", yieldBloxAggregator),
		linkedPoolRec(100, "CPOOLUNLINKED", ""),
		absentOraclePoolRec(100, "CPOOLABSENT"),
	)

	var oracleRef, backstopRef string
	if err := store.pool.QueryRow(ctx,
		`SELECT oracle_ref, backstop_ref FROM blend_pool_config WHERE entity_key='CPOOLLINKED'`,
	).Scan(&oracleRef, &backstopRef); err != nil {
		t.Fatalf("query pool oracle_ref: %v", err)
	}
	if oracleRef != yieldBloxAggregator {
		t.Fatalf("oracle_ref = %q, want the pool's aggregator %q", oracleRef, yieldBloxAggregator)
	}
	if backstopRef != "CBACKSTOP" {
		t.Fatalf("backstop_ref = %q, want CBACKSTOP", backstopRef)
	}

	// The consumer join, spelled out: resolve the pool's oracle, then take that
	// oracle's newest price at or before the ledger, scaled by the oracle's own
	// decimals (7 here, so 12500000 reads back as 1.25).
	const joinSQL = `
		SELECT p.price_scaled
		  FROM blend_pool_config c
		  JOIN blend_oracle_price_scaled p
		    ON p.oracle_id = c.oracle_ref
		   AND p.asset_index = 0
		   AND p.ledger <= $2
		   AND NOT p.removed
		 WHERE c.entity_key = $1 AND NOT c.removed
		 ORDER BY p.ledger DESC
		 LIMIT 1`

	var scaled float64
	if err := store.pool.QueryRow(ctx, joinSQL, "CPOOLLINKED", 100).Scan(&scaled); err != nil {
		t.Fatalf("linked pool should resolve a price through oracle_ref: %v", err)
	}
	if scaled < 1.2499 || scaled > 1.2501 {
		t.Fatalf("resolved price = %v, want ~1.25", scaled)
	}

	for _, pool := range []string{"CPOOLUNLINKED", "CPOOLABSENT"} {
		rows, err := store.pool.Query(ctx, joinSQL, pool, 100)
		if err != nil {
			t.Fatalf("query %s: %v", pool, err)
		}
		matched := rows.Next()
		rows.Close()
		if matched {
			t.Fatalf("%s names no oracle and must resolve no price; it matched a price row instead", pool)
		}
	}

	// The two absences stay distinguishable in gold: a stated null reads as
	// SQL NULL, the legacy empty string reads as ''. A consumer deciding on
	// oracle_ref can tell "the fold said there is none" from "an old row that
	// could not say" only while this holds.
	var absentIsNull, legacyIsEmpty bool
	if err := store.pool.QueryRow(ctx,
		`SELECT (SELECT oracle_ref IS NULL FROM blend_pool_config WHERE entity_key='CPOOLABSENT'),
		        (SELECT oracle_ref = '' FROM blend_pool_config WHERE entity_key='CPOOLUNLINKED')`,
	).Scan(&absentIsNull, &legacyIsEmpty); err != nil {
		t.Fatalf("query oracle_ref encodings: %v", err)
	}
	if !absentIsNull || !legacyIsEmpty {
		t.Fatalf("oracle_ref encodings: null payload IS NULL = %v, legacy '' = '' is %v; want both true", absentIsNull, legacyIsEmpty)
	}
}

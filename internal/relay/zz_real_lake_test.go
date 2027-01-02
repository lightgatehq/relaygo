//go:build realrpc

// Opt-in network test: go test -tags realrpc -run TestZZRealLakeSeedsFeeds ./internal/relay/
// with RELAY_REAL_RPC set. Left out of the default build so the CI gate that
// fails on a skipped test in this package stays strict.

package relay

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/orion/lightgate-relay/internal/config"
)

// Real data, not committed: RELAY_REAL_RPC and RELAY_REAL_LEDGER (0 = tip-300).
func TestZZRealLakeSeedsFeeds(t *testing.T) {
	rpc := os.Getenv("RELAY_REAL_RPC")
	if rpc == "" {
		t.Skip("RELAY_REAL_RPC unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	feeds := []string{"CAFJZQWSED6YAWZU3GWRTOCNPPCGBN32L7QV43XX5LZLFTK6JLN34DLN", "CALI2BYU2JE6WVRUFYTS6MSBNEHGJ35P4AVCZYF3B6QOE3QKOB2PLE6M"}
	control := "CBAKAZUEJBAFA2DCGBRS2WKJT3FNIMJBHTFL76AY7XMAVEINQNNIQWAO"
	ids := append(append([]string{}, feeds...), control)
	client := NewLedgerEntriesClient(rpc)
	defer client.Close()
	var keys []string
	for _, id := range ids {
		k, err := contractInstanceLedgerKey(id)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	resp, err := client.GetLedgerEntries(ctx, protocol.GetLedgerEntriesRequest{Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("endpoint latest=%d", resp.LatestLedger)
	for _, e := range resp.Entries {
		t.Logf("endpoint entry last_modified=%d", e.LastModifiedLedger)
	}
	ledger, _ := strconv.ParseInt(os.Getenv("RELAY_REAL_LEDGER"), 10, 64)
	if ledger == 0 {
		ledger = int64(resp.LatestLedger) - 300
	}
	primary := NewLedgerEntryBuildSeeder(client)
	direct, err := primary.SeedBuilds(ctx, ids, ledger)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ledger=%d endpoint only: %d of %d verified: %v", ledger, len(direct), len(ids), direct)
	cfg := &config.RelayConfig{NetworkPassphrase: network.PublicNetworkPassphrase, Replay: config.RelayReplayConfig{Source: config.ReplaySourceCDP,
		CDP: config.RelayCDPConfig{DatastoreType: "S3", DestinationBucketPath: "aws-public-blockchain/v1.1/stellar/ledgers/pubnet", Region: "us-east-2", NumWorkers: 4, BufferSize: 64}}}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	seeder := NewLakeFallbackSeeder(primary, NewCDPLakeReaderOpener(cfg, logger), network.PublicNetworkPassphrase, DefaultLakeSeedWindow, logger)
	start := time.Now()
	got, err := seeder.SeedBuilds(ctx, ids, ledger)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("with lake (%s): %d of %d verified", time.Since(start).Round(time.Second), len(got), len(ids))
	for _, id := range ids {
		b, ok := got[id]
		_, viaEndpoint := direct[id]
		t.Logf("  %s verified=%v via_endpoint=%v build=%s written_at=%d", id, ok, viaEndpoint, b.Executable, b.Ledger)
		if !ok || b.Ledger > ledger {
			t.Errorf("%s: not verified at %d", id, ledger)
		}
	}
	for _, id := range feeds {
		if _, ok := direct[id]; ok {
			t.Logf("note: endpoint verified %s directly (not rewritten since %d)", id, ledger)
		}
	}
}

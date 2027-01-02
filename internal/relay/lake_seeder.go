package relay

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"

	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// Reading a build at a ledger from the ledger lake.
//
// A ledger-entry endpoint answers as of its latest ledger. A contract whose
// instance was written after the ledger being verified (a Reflector feed
// rewrites its instance every round) is reported as last modified after it,
// and that entry says nothing about the ledger: the contract stays
// unverified. The lake still holds every ledger. The instance in force at
// ledger L is the one written by the latest instance write at or before L,
// so walking the ledgers (L-window, L] and keeping each contract's last
// instance write gives exactly that build. A contract whose last write is
// older than the window stays unverified; nothing is guessed.

// LakeLedgerReader reads contiguous ledgers from the ledger lake.
type LakeLedgerReader interface {
	ReadBundles(ctx context.Context, fromLedger, toLedger int64) ([]*db.RawLedgerBundle, error)
	Close()
}

// DefaultLakeSeedWindow is how many ledgers before the verified ledger the
// lake walk reads (about 1.5 hours of pubnet). A price feed is rewritten
// every few minutes.
const DefaultLakeSeedWindow = 1000

type lakeFallbackSeeder struct {
	primary    BuildSeeder
	open       func(ctx context.Context) (LakeLedgerReader, error)
	passphrase string
	window     int64
	logger     *slog.Logger
}

// NewLakeFallbackSeeder seeds through primary (a ledger-entry endpoint) and
// reads from the lake the contracts primary leaves unverified. An error from
// primary is returned as is: without the endpoint, nothing says which
// contracts were last written before the window.
func NewLakeFallbackSeeder(primary BuildSeeder, open func(ctx context.Context) (LakeLedgerReader, error), passphrase string, window int64, logger *slog.Logger) BuildSeeder {
	if window <= 0 {
		window = DefaultLakeSeedWindow
	}
	return &lakeFallbackSeeder{primary: primary, open: open, passphrase: passphrase, window: window, logger: logger}
}

// NewCDPLakeReaderOpener opens a lake reader over the replay.cdp datastore
// settings (the public ledger lake by default), one per walk.
func NewCDPLakeReaderOpener(cfg *config.RelayConfig, logger *slog.Logger) func(ctx context.Context) (LakeLedgerReader, error) {
	return func(ctx context.Context) (LakeLedgerReader, error) {
		src, err := openCDPSource(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return &cdpLakeReader{src: src, logger: logger}, nil
	}
}

// cdpLakeReader reads one ascending walk from a CDP source: the range is
// prepared on the first read, then read in batches.
type cdpLakeReader struct {
	src      *CDPSource
	logger   *slog.Logger
	prepared bool
	next     int64
}

const cdpLakeBatch = 256

func (r *cdpLakeReader) ReadBundles(ctx context.Context, fromLedger, toLedger int64) ([]*db.RawLedgerBundle, error) {
	if fromLedger <= 0 || fromLedger > toLedger {
		return nil, fmt.Errorf("invalid lake range %d..%d", fromLedger, toLedger)
	}
	if !r.prepared {
		if err := r.src.Backend.PrepareRange(ctx, ledgerbackend.BoundedRange(uint32(fromLedger), uint32(toLedger))); err != nil {
			return nil, fmt.Errorf("prepare lake range %d..%d: %w", fromLedger, toLedger, err)
		}
		r.prepared, r.next = true, fromLedger
	}
	if fromLedger != r.next {
		return nil, fmt.Errorf("lake walk out of order: ledger %d, want %d", fromLedger, r.next)
	}
	end := min(toLedger, fromLedger+cdpLakeBatch-1)
	out := make([]*db.RawLedgerBundle, 0, end-fromLedger+1)
	for seq := fromLedger; seq <= end; seq++ {
		lcm, err := r.src.Backend.GetLedger(ctx, uint32(seq))
		if err != nil {
			return nil, fmt.Errorf("get lake ledger %d: %w", seq, err)
		}
		if actual := int64(lcm.LedgerSequence()); actual != seq {
			return nil, fmt.Errorf("lake ledger sequence mismatch: requested %d decoded %d", seq, actual)
		}
		raw, err := lcm.MarshalBinary()
		if err != nil {
			return nil, fmt.Errorf("marshal lake ledger %d: %w", seq, err)
		}
		hash := lcm.LedgerHash()
		out = append(out, &db.RawLedgerBundle{LedgerSeq: seq, LedgerHash: hex.EncodeToString(hash[:]), CloseTime: lcm.ClosedAt(), SourceName: "cdp", RawMeta: raw})
	}
	r.next = end + 1
	return out, nil
}

func (r *cdpLakeReader) Close() {
	if err := r.src.Close(); err != nil && r.logger != nil {
		r.logger.Warn("close ledger lake reader", "error", err)
	}
}

func (s *lakeFallbackSeeder) SeedBuilds(ctx context.Context, contracts []string, ledger int64) (versions.Builds, error) {
	got, err := s.primary.SeedBuilds(ctx, contracts, ledger)
	if err != nil {
		return nil, err
	}
	if got == nil {
		got = versions.Builds{}
	}
	missing := map[string]struct{}{}
	for _, id := range contracts {
		if _, ok := got[id]; !ok {
			missing[id] = struct{}{}
		}
	}
	if len(missing) == 0 {
		return got, nil
	}
	found, err := s.walk(ctx, missing, ledger)
	if err != nil {
		// The lake read failed: what primary established stands, the rest
		// stays unverified (refuses at its first dependent write).
		if s.logger != nil {
			s.logger.Warn("ledger lake read for unverified contract builds failed; they stay unverified",
				"ledger", ledger, "contracts", len(missing), "error", err)
		}
		return got, nil
	}
	for id, b := range found {
		got[id] = b
	}
	if s.logger != nil {
		s.logger.Info("contract builds read from the ledger lake",
			"ledger", ledger, "window", s.window, "asked", len(missing), "found", len(found))
	}
	return got, nil
}

// walk returns, for each contract in want, the build of its last instance
// write in (ledger-window, ledger], unless a later change in the window
// removed the instance.
func (s *lakeFallbackSeeder) walk(ctx context.Context, want map[string]struct{}, ledger int64) (versions.Builds, error) {
	from := ledger - s.window + 1
	if from < 2 {
		from = 2
	}
	last, _, err := walkLake(ctx, s.open, s.passphrase, want, from, ledger)
	return last, err
}

// GapVerifier checks a range of ledgers no enforcing relay folded.
type GapVerifier interface {
	// VerifyGap reads every ledger in (from, to] and returns, for each
	// contract in contracts, its last instance write there (changed) or that
	// its instance was removed there (removed). A contract in neither ran the
	// same build at to as at from.
	VerifyGap(ctx context.Context, contracts []string, from, to int64) (changed versions.Builds, removed map[string]struct{}, err error)
	// MaxGap is the longest range it reads.
	MaxGap() int64
}

// DefaultLakeMaxGap is the longest unverified range the lake walk checks at
// a start (about a day of pubnet). A longer gap is read again through the
// ledger-entry endpoint.
const DefaultLakeMaxGap = 20000

type lakeGapVerifier struct {
	open       func(ctx context.Context) (LakeLedgerReader, error)
	passphrase string
	maxGap     int64
}

// NewLakeGapVerifier checks unverified ranges against the ledger lake.
func NewLakeGapVerifier(open func(ctx context.Context) (LakeLedgerReader, error), passphrase string, maxGap int64) GapVerifier {
	if maxGap <= 0 {
		maxGap = DefaultLakeMaxGap
	}
	return &lakeGapVerifier{open: open, passphrase: passphrase, maxGap: maxGap}
}

func (g *lakeGapVerifier) MaxGap() int64 { return g.maxGap }

func (g *lakeGapVerifier) VerifyGap(ctx context.Context, contracts []string, from, to int64) (versions.Builds, map[string]struct{}, error) {
	want := map[string]struct{}{}
	for _, id := range contracts {
		want[id] = struct{}{}
	}
	return walkLake(ctx, g.open, g.passphrase, want, from+1, to)
}

// walkLake reads ledgers [from, to] and returns each wanted contract's last
// instance write, and the contracts whose instance a later change removed.
func walkLake(ctx context.Context, openReader func(ctx context.Context) (LakeLedgerReader, error), passphrase string, want map[string]struct{}, from, to int64) (versions.Builds, map[string]struct{}, error) {
	if from < 2 {
		from = 2
	}
	reader, err := openReader(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer reader.Close()
	last := versions.Builds{}
	removed := map[string]struct{}{}
	for seq := from; seq <= to; {
		bundles, err := reader.ReadBundles(ctx, seq, to)
		if err != nil {
			return nil, nil, err
		}
		if len(bundles) == 0 {
			return nil, nil, fmt.Errorf("ledger lake returned no ledgers at %d", seq)
		}
		for _, b := range bundles {
			if b.LedgerSeq != seq {
				return nil, nil, fmt.Errorf("ledger lake returned ledger %d, want %d", b.LedgerSeq, seq)
			}
			changes, _, err := state.ExtractContractDataChanges(passphrase, b.RawMeta)
			if err != nil {
				return nil, nil, fmt.Errorf("extract ledger %d: %w", seq, err)
			}
			applyInstanceChanges(last, removed, want, changes, seq)
			seq++
		}
	}
	return last, removed, nil
}

// applyInstanceChanges folds one ledger's instance changes of the wanted
// contracts into last (and removed).
func applyInstanceChanges(last versions.Builds, removed map[string]struct{}, want map[string]struct{}, changes []bindings.ContractDataChange, seq int64) {
	for _, c := range changes {
		if _, ok := want[c.ContractID]; !ok || !versions.IsInstanceKey(c.KeyXDR) {
			continue
		}
		exec := versions.Executable("")
		if versions.IsInstanceWrite(c) {
			exec = versions.ExecutableOf(*c.ValueXDR)
		}
		if exec == "" {
			delete(last, c.ContractID)
			removed[c.ContractID] = struct{}{}
			continue
		}
		delete(removed, c.ContractID)
		last[c.ContractID] = bindings.ContractBuild{Executable: string(exec), Ledger: seq}
	}
}

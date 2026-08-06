package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/ingest/ledgerbackend"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/support/datastore"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/config"
	"github.com/orion/lightgate-relay/internal/db"
	"github.com/orion/lightgate-relay/internal/observability"
	"github.com/orion/lightgate-relay/internal/store/orion"
)

// fakeCDPBackend serves canned close metas keyed by sequence and records every
// PrepareRange/GetLedger call. A sequence with no meta behaves like a missing
// object; seqErr forces a backend error at one ledger.
type fakeCDPBackend struct {
	metas        map[uint32]xdr.LedgerCloseMeta
	prepareCalls []ledgerbackend.Range
	getCalls     []uint32
	prepareErr   error
	seqErr       map[uint32]error
	fetchDelay   map[uint32]time.Duration
	closed       bool
}

func (f *fakeCDPBackend) PrepareRange(ctx context.Context, r ledgerbackend.Range) error {
	if f.prepareErr != nil {
		return f.prepareErr
	}
	f.prepareCalls = append(f.prepareCalls, r)
	return nil
}

func (f *fakeCDPBackend) GetLedger(ctx context.Context, sequence uint32) (xdr.LedgerCloseMeta, error) {
	f.getCalls = append(f.getCalls, sequence)
	if err := f.seqErr[sequence]; err != nil {
		return xdr.LedgerCloseMeta{}, err
	}
	if d := f.fetchDelay[sequence]; d > 0 {
		if err := sleepContext(ctx, d); err != nil {
			return xdr.LedgerCloseMeta{}, err
		}
	}
	meta, ok := f.metas[sequence]
	if !ok {
		return xdr.LedgerCloseMeta{}, fmt.Errorf("object for ledger %d not found", sequence)
	}
	return meta, nil
}

func (f *fakeCDPBackend) Close() error {
	f.closed = true
	return nil
}

// cdpReplayService wires a Service for CDP loop tests: no database (the fold
// and resume seams are stubbed per test), no registry (the discovery scan is a
// documented nil-registry no-op), parked metrics/health.
func cdpReplayService(t *testing.T, start, end int64, chunk uint32) *Service {
	t.Helper()
	return &Service{
		Config: &config.RelayConfig{
			Mode:              "replay",
			NetworkPassphrase: "Public Global Stellar Network ; September 2015",
			Replay: config.RelayReplayConfig{
				Source:      config.ReplaySourceCDP,
				EventSource: "raw_meta",
				StartLedger: start,
				EndLedger:   end,
				CDP:         config.RelayCDPConfig{PrepareChunkLedgers: chunk},
			},
			Cursor: config.RelayCursorConfig{Name: "relay_blend_cdp_test"},
		},
		Metrics: observability.NewRelayMetrics(prometheus.NewRegistry()),
		Health:  &observability.HealthState{},
		Logger:  slog.New(slog.DiscardHandler),
	}
}

// installFakeSource points the service at the fake backend and returns it.
func installFakeSource(svc *Service, backend *fakeCDPBackend) {
	svc.OpenCDPSource = func(ctx context.Context, cfg *config.RelayConfig) (*CDPSource, error) {
		return &CDPSource{
			Backend: backend,
			Schema:  datastore.DataStoreSchema{LedgersPerFile: 64, FilesPerPartition: 10, FileExtension: ".xdr.zst"},
		}, nil
	}
}

// cdpTestMeta builds an empty V1 close meta at seq with the given close time:
// no transactions, so the SDK change reader has nothing to resolve.
func cdpTestMeta(t *testing.T, seq uint32, closeUnix int64) xdr.LedgerCloseMeta {
	t.Helper()
	return xdr.LedgerCloseMeta{
		V: 1,
		V1: &xdr.LedgerCloseMetaV1{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{
					LedgerVersion: 23,
					LedgerSeq:     xdr.Uint32(seq),
					ScpValue:      xdr.StellarValue{CloseTime: xdr.TimePoint(closeUnix)},
				},
			},
			TxSet: xdr.GeneralizedTransactionSet{
				V:       1,
				V1TxSet: &xdr.TransactionSetV1{Phases: []xdr.TransactionPhase{}},
			},
		},
	}
}

// cdpTestMetaWithEventAndData builds one ledger carrying BOTH a raw-meta
// contract event and a contract-data LedgerEntryChange — the two inputs
// processBundlePre must receive from the shared decode. The transaction
// envelope sits in the tx set with its real hash so the SDK change reader can
// resolve it.
func cdpTestMetaWithEventAndData(t *testing.T, seq uint32, closeUnix int64) xdr.LedgerCloseMeta {
	t.Helper()
	contract, _ := rawMetaTestContract(t, 0x44)
	event := rawMetaTestEvent(t, contract, "supply")

	sym := xdr.ScSymbol("counter")
	u32 := xdr.Uint32(7)
	entry := xdr.ContractDataEntry{
		Contract:   xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &contract},
		Key:        xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym},
		Durability: xdr.ContractDataDurabilityPersistent,
		Val:        xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &u32},
	}
	ledgerEntry := xdr.LedgerEntry{
		LastModifiedLedgerSeq: xdr.Uint32(seq),
		Data:                  xdr.LedgerEntryData{Type: xdr.LedgerEntryTypeContractData, ContractData: &entry},
	}
	txMeta, err := xdr.NewTransactionMeta(3, xdr.TransactionMetaV3{
		TxChangesAfter: xdr.LedgerEntryChanges{{
			Type:    xdr.LedgerEntryChangeTypeLedgerEntryCreated,
			Created: &ledgerEntry,
		}},
		SorobanMeta: &xdr.SorobanTransactionMeta{
			Events:      []xdr.ContractEvent{event},
			ReturnValue: xdr.ScVal{Type: xdr.ScValTypeScvVoid},
		},
	})
	if err != nil {
		t.Fatalf("transaction meta: %v", err)
	}

	var ed25519 xdr.Uint256
	ed25519[31] = 0x01
	tx := xdr.Transaction{
		SourceAccount: xdr.MuxedAccount{Type: xdr.CryptoKeyTypeKeyTypeEd25519, Ed25519: &ed25519},
		Fee:           100,
		SeqNum:        1,
		Cond:          xdr.Preconditions{Type: xdr.PreconditionTypePrecondNone},
		Operations:    []xdr.Operation{},
	}
	envelope := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1:   &xdr.TransactionV1Envelope{Tx: tx},
	}
	txHash, err := network.HashTransaction(tx, "Public Global Stellar Network ; September 2015")
	if err != nil {
		t.Fatalf("hash transaction: %v", err)
	}
	resultResult, err := xdr.NewTransactionResultResult(xdr.TransactionResultCodeTxSuccess, []xdr.OperationResult{})
	if err != nil {
		t.Fatalf("transaction result: %v", err)
	}
	return xdr.LedgerCloseMeta{
		V: 1,
		V1: &xdr.LedgerCloseMetaV1{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{
					LedgerVersion: 23,
					LedgerSeq:     xdr.Uint32(seq),
					ScpValue:      xdr.StellarValue{CloseTime: xdr.TimePoint(closeUnix)},
				},
			},
			TxSet: xdr.GeneralizedTransactionSet{
				V: 1,
				V1TxSet: &xdr.TransactionSetV1{Phases: []xdr.TransactionPhase{{
					V: 0,
					V0Components: &[]xdr.TxSetComponent{
						{
							Type: xdr.TxSetComponentTypeTxsetCompTxsMaybeDiscountedFee,
							TxsMaybeDiscountedFee: &xdr.TxSetComponentTxsMaybeDiscountedFee{
								Txs: []xdr.TransactionEnvelope{envelope},
							},
						},
					},
				}}},
			},
			TxProcessing: []xdr.TransactionResultMeta{{
				Result: xdr.TransactionResultPair{
					TransactionHash: txHash,
					Result:          xdr.TransactionResult{Result: resultResult},
				},
				TxApplyProcessing: txMeta,
			}},
		},
	}
}

func metasRange(t *testing.T, from, to int64) map[uint32]xdr.LedgerCloseMeta {
	t.Helper()
	metas := map[uint32]xdr.LedgerCloseMeta{}
	for seq := from; seq <= to; seq++ {
		metas[uint32(seq)] = cdpTestMeta(t, uint32(seq), 1_700_000_000+seq)
	}
	return metas
}

// Buffer settings come from the resolved manifest + config overrides, never a
// hardcoded object layout: schema fields stay zero unless explicitly set (the
// bucket's manifest resolves them), and buffer/worker/retry overrides map
// through with the ingest source's worker clamp.
func TestCDPSourceConfigIsManifestDriven(t *testing.T) {
	t.Parallel()

	cfg := &config.RelayConfig{
		NetworkPassphrase: "Test SDF Network ; September 2015",
		Replay:            config.RelayReplayConfig{CDP: config.RelayCDPConfig{}},
	}
	dsCfg := cdpDataStoreConfig(cfg)
	if dsCfg.Schema.LedgersPerFile != 0 || dsCfg.Schema.FilesPerPartition != 0 {
		t.Fatalf("schema must stay manifest-resolved (zeros), got %+v", dsCfg.Schema)
	}

	cfg.Replay.CDP = config.RelayCDPConfig{
		DatastoreType:         "S3",
		DestinationBucketPath: "example-bucket/ledgers",
		Region:                "us-east-2",
		LedgersPerBatch:       64,
		BatchesPerPartition:   10,
		BufferSize:            2,
		RetryLimit:            3,
		RetryWait:             5 * time.Second,
	}
	dsCfg = cdpDataStoreConfig(cfg)
	if dsCfg.Params["destination_bucket_path"] != "example-bucket/ledgers" || dsCfg.Params["region"] != "us-east-2" {
		t.Fatalf("bucket/region did not map: %+v", dsCfg.Params)
	}
	if dsCfg.Schema.LedgersPerFile != 64 || dsCfg.Schema.FilesPerPartition != 10 {
		t.Fatalf("explicit schema overrides did not map: %+v", dsCfg.Schema)
	}
	buf := cdpBufferConfig(cfg, 64)
	if buf.BufferSize != 2 || buf.RetryLimit != 3 || buf.RetryWait != 5*time.Second {
		t.Fatalf("buffer overrides did not map: %+v", buf)
	}
	if buf.NumWorkers != 2 {
		t.Fatalf("unset num_workers must clamp to buffer_size 2, got %d", buf.NumWorkers)
	}

	cfg.Replay.CDP.BufferSize = 0
	cfg.Replay.CDP.NumWorkers = 12
	buf = cdpBufferConfig(cfg, 64)
	if buf.NumWorkers != 12 {
		t.Fatalf("explicit num_workers must win, got %d", buf.NumWorkers)
	}
	if buf.BufferSize == 2 {
		t.Fatal("zero buffer_size must keep the SDK default")
	}

	fs := &config.RelayConfig{
		NetworkPassphrase: "Test SDF Network ; September 2015",
		Replay: config.RelayReplayConfig{CDP: config.RelayCDPConfig{
			DatastoreType:   "Filesystem",
			DestinationPath: "/tmp/lake",
		}},
	}
	if got := cdpDataStoreConfig(fs).Params["destination_path"]; got != "/tmp/lake" {
		t.Fatalf("filesystem destination_path = %q", got)
	}
}

// A bounded range starting and ending mid-chunk yields every ledger exactly
// once, in order, with PrepareRange called per chunk.
func TestCDPReplayFoldsEveryLedgerOnceInOrder(t *testing.T) {
	t.Parallel()
	const start, end, chunk = int64(3), int64(11), uint32(4)
	svc := cdpReplayService(t, start, end, chunk)
	backend := &fakeCDPBackend{metas: metasRange(t, start, end)}
	installFakeSource(svc, backend)

	var folded []int64
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		folded = append(folded, bundle.LedgerSeq)
		return nil
	}
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatalf("runReplayCDP: %v", err)
	}

	want := []int64{3, 4, 5, 6, 7, 8, 9, 10, 11}
	if fmt.Sprint(folded) != fmt.Sprint(want) {
		t.Fatalf("folded %v, want %v", folded, want)
	}
	if len(backend.getCalls) != len(want) {
		t.Fatalf("GetLedger calls %v, want one per ledger", backend.getCalls)
	}
	for i, seq := range backend.getCalls {
		if int64(seq) != want[i] {
			t.Fatalf("GetLedger calls out of order: %v", backend.getCalls)
		}
	}
	wantRanges := []string{"[3,6]", "[7,10]", "[11,11]"}
	if len(backend.prepareCalls) != len(wantRanges) {
		t.Fatalf("PrepareRange calls %v, want %v", backend.prepareCalls, wantRanges)
	}
	for i, r := range backend.prepareCalls {
		if r.String() != wantRanges[i] {
			t.Fatalf("PrepareRange %d = %s, want %s", i, r.String(), wantRanges[i])
		}
	}
	if !backend.closed {
		t.Fatal("backend must be closed when the run exits")
	}
}

func TestActivityManifestCDPUsesExactRangeWithoutPersistence(t *testing.T) {
	const start, end = int64(40), int64(42)
	svc := cdpReplayService(t, start, end, 2)
	svc.ActivityManifestMode = true
	backend := &fakeCDPBackend{metas: map[uint32]xdr.LedgerCloseMeta{}}
	for seq := start; seq <= end; seq++ {
		backend.metas[uint32(seq)] = cdpTestMeta(t, uint32(seq), 1_700_000_000+seq)
	}
	installFakeSource(svc, backend)
	var folded, persisted int
	svc.handleBundlePre = func(context.Context, *db.RawLedgerBundle, *predecodedLedger) error {
		folded++
		return nil
	}
	svc.persistBatchFn = func(context.Context, int64, []orion.LedgerPersist) error {
		persisted++
		return nil
	}
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatal(err)
	}
	if folded != 3 || persisted != 0 {
		t.Fatalf("folded=%d persisted=%d, want 3/0", folded, persisted)
	}
}

// The native meta feeds the shared decode: both the raw-meta contract events
// and the contract-data changes arrive at processBundlePre, with the close
// time taken from the same meta.
func TestCDPReplayNativeMetaDecodesEventsAndChanges(t *testing.T) {
	t.Parallel()
	const seq = int64(42)
	const closeUnix = int64(1_700_000_042)
	svc := cdpReplayService(t, seq, seq, 4)
	backend := &fakeCDPBackend{metas: map[uint32]xdr.LedgerCloseMeta{
		uint32(seq): cdpTestMetaWithEventAndData(t, uint32(seq), closeUnix),
	}}
	installFakeSource(svc, backend)

	var gotBundle *db.RawLedgerBundle
	var gotPre *predecodedLedger
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		gotBundle, gotPre = bundle, pre
		return nil
	}
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatalf("runReplayCDP: %v", err)
	}
	if gotBundle == nil || gotPre == nil {
		t.Fatal("processBundlePre was never called")
	}
	if len(gotBundle.ContractEvents) != 1 {
		t.Fatalf("raw-meta contract events = %d, want 1", len(gotBundle.ContractEvents))
	}
	if len(gotPre.changes) == 0 {
		t.Fatal("contract-data changes must reach the fold")
	}
	wantClose := time.Unix(closeUnix, 0).UTC()
	if !gotBundle.CloseTime.Equal(wantClose) {
		t.Fatalf("bundle close time %v, want %v (from the meta)", gotBundle.CloseTime, wantClose)
	}
	if !gotPre.closeTime.Equal(wantClose) {
		t.Fatalf("predecoded close time %v, want %v", gotPre.closeTime, wantClose)
	}
	// The bundle's raw meta round-trips back to the same ledger.
	var roundTrip xdr.LedgerCloseMeta
	if err := xdr.SafeUnmarshal(gotBundle.RawMeta, &roundTrip); err != nil {
		t.Fatalf("bundle raw meta does not decode: %v", err)
	}
	if roundTrip.LedgerSequence() != uint32(seq) {
		t.Fatalf("round-tripped meta sequence %d, want %d", roundTrip.LedgerSequence(), seq)
	}
}

// Fetch latencies may vary arbitrarily (the SDK buffer fetches ahead
// internally); the fold stays strictly in ledger order regardless.
func TestCDPReplayFoldOrderIndependentOfFetchLatency(t *testing.T) {
	t.Parallel()
	const start, end = int64(3), int64(11)
	svc := cdpReplayService(t, start, end, 4)
	backend := &fakeCDPBackend{
		metas: metasRange(t, start, end),
		// Later ledgers return fast, earlier ones slow — the worst case for an
		// unordered source.
		fetchDelay: map[uint32]time.Duration{
			3: 30 * time.Millisecond,
			4: 20 * time.Millisecond,
			5: 10 * time.Millisecond,
		},
	}
	installFakeSource(svc, backend)

	var folded []int64
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		folded = append(folded, bundle.LedgerSeq)
		return nil
	}
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatalf("runReplayCDP: %v", err)
	}
	want := []int64{3, 4, 5, 6, 7, 8, 9, 10, 11}
	if fmt.Sprint(folded) != fmt.Sprint(want) {
		t.Fatalf("folded %v, want strictly ordered %v", folded, want)
	}
}

// Source failures are hard errors at the owed ledger: a missing object, a
// decoded-sequence mismatch, an end shortfall, a decode failure, and
// cancellation each stop the run with the offending ledger named, never a
// clean completion.
func TestCDPReplayHardErrors(t *testing.T) {
	t.Parallel()

	t.Run("missing object fails at the owed ledger", func(t *testing.T) {
		t.Parallel()
		svc := cdpReplayService(t, 3, 11, 4)
		backend := &fakeCDPBackend{metas: metasRange(t, 3, 11)}
		delete(backend.metas, 7)
		installFakeSource(svc, backend)
		var folded []int64
		svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
			folded = append(folded, bundle.LedgerSeq)
			return nil
		}
		err := svc.runReplayCDP(context.Background())
		if err == nil || !strings.Contains(err.Error(), "get cdp ledger 7") {
			t.Fatalf("missing object must fail at ledger 7, got %v", err)
		}
		if fmt.Sprint(folded) != fmt.Sprint([]int64{3, 4, 5, 6}) {
			t.Fatalf("folded %v before the failure, want [3 4 5 6]", folded)
		}
	})

	t.Run("sequence mismatch fails", func(t *testing.T) {
		t.Parallel()
		svc := cdpReplayService(t, 3, 11, 4)
		backend := &fakeCDPBackend{metas: metasRange(t, 3, 11)}
		backend.metas[7] = cdpTestMeta(t, 8, 1_700_000_008) // wrong payload for 7
		installFakeSource(svc, backend)
		svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
			return nil
		}
		err := svc.runReplayCDP(context.Background())
		if err == nil || !strings.Contains(err.Error(), "requested ledger 7 decoded to 8") {
			t.Fatalf("sequence mismatch must fail, got %v", err)
		}
	})

	t.Run("end shortfall fails at the first missing ledger", func(t *testing.T) {
		t.Parallel()
		svc := cdpReplayService(t, 3, 11, 4)
		backend := &fakeCDPBackend{metas: metasRange(t, 3, 9)} // source ends at 9
		installFakeSource(svc, backend)
		svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
			return nil
		}
		err := svc.runReplayCDP(context.Background())
		if err == nil || !strings.Contains(err.Error(), "get cdp ledger 10") {
			t.Fatalf("short end must fail at ledger 10, got %v", err)
		}
	})

	t.Run("decode failure fails at the owed ledger", func(t *testing.T) {
		t.Parallel()
		svc := cdpReplayService(t, 3, 11, 4)
		installFakeSource(svc, &fakeCDPBackend{metas: metasRange(t, 3, 11)})
		svc.decodeLedgerAhead = func(bundle *db.RawLedgerBundle) (*predecodedLedger, error) {
			if bundle.LedgerSeq == 5 {
				return nil, errors.New("synthetic decode failure")
			}
			return svc.decodeAhead(bundle)
		}
		var folded []int64
		svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
			folded = append(folded, bundle.LedgerSeq)
			return nil
		}
		err := svc.runReplayCDP(context.Background())
		if err == nil || !strings.Contains(err.Error(), "decode cdp ledger 5") {
			t.Fatalf("decode failure must fail at ledger 5, got %v", err)
		}
		if fmt.Sprint(folded) != fmt.Sprint([]int64{3, 4}) {
			t.Fatalf("folded %v before the failure, want [3 4]", folded)
		}
	})

	t.Run("prepare failure propagates", func(t *testing.T) {
		t.Parallel()
		svc := cdpReplayService(t, 3, 11, 4)
		installFakeSource(svc, &fakeCDPBackend{
			metas:      metasRange(t, 3, 11),
			prepareErr: errors.New("bucket unreachable"),
		})
		err := svc.runReplayCDP(context.Background())
		if err == nil || !strings.Contains(err.Error(), "prepare cdp ledger range") {
			t.Fatalf("prepare failure must propagate, got %v", err)
		}
	})

	t.Run("cancellation fails the run", func(t *testing.T) {
		t.Parallel()
		svc := cdpReplayService(t, 3, 11, 4)
		installFakeSource(svc, &fakeCDPBackend{metas: metasRange(t, 3, 11)})
		ctx, cancel := context.WithCancel(context.Background())
		var folded []int64
		svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
			folded = append(folded, bundle.LedgerSeq)
			if bundle.LedgerSeq == 4 {
				cancel()
			}
			return nil
		}
		err := svc.runReplayCDP(ctx)
		if err == nil || !strings.Contains(err.Error(), "cancelled at ledger 5") {
			t.Fatalf("cancellation must fail the run, got %v", err)
		}
		if fmt.Sprint(folded) != fmt.Sprint([]int64{3, 4}) {
			t.Fatalf("folded %v before cancellation, want [3 4]", folded)
		}
	})
}

// Zero start with no gold cursor is a hard error — never a silent floor start
// — and the source is not even opened.
func TestCDPReplayZeroStartWithoutCursorFails(t *testing.T) {
	t.Parallel()
	svc := cdpReplayService(t, 0, 11, 4)
	svc.cursorStartFn = func(ctx context.Context) (int64, bool, error) {
		return 0, false, nil
	}
	sourceOpened := false
	svc.OpenCDPSource = func(ctx context.Context, cfg *config.RelayConfig) (*CDPSource, error) {
		sourceOpened = true
		return &CDPSource{}, nil
	}
	err := svc.runReplayCDP(context.Background())
	if err == nil || !strings.Contains(err.Error(), "resume-only") {
		t.Fatalf("zero start without a cursor must fail, got %v", err)
	}
	if sourceOpened {
		t.Fatal("the CDP source must not open when range resolution fails")
	}
}

// A resume restores the latest complete checkpoint at/before the cursor and
// reopens the source at checkpoint+1: committed ledgers are never re-fetched
// or re-folded, and the config/positions gold hydration stays out of the
// checkpoint path.
func TestCDPReplayResumeStartsAtCheckpointPlusOne(t *testing.T) {
	t.Parallel()
	const cursor, checkpoint, end = int64(100), int64(90), int64(95)
	svc := cdpReplayService(t, 0, end, 4)
	svc.cursorStartFn = func(ctx context.Context) (int64, bool, error) {
		return cursor, true, nil
	}
	var restoreAt int64
	svc.restoreCheckpointFn = func(ctx context.Context, atOrBefore int64) (int64, bool, error) {
		restoreAt = atOrBefore
		return checkpoint, true, nil
	}
	svc.seedResumeStateFn = func(ctx context.Context, cursor int64) error {
		t.Fatal("checkpoint resume must not seed from gold")
		return nil
	}
	backend := &fakeCDPBackend{metas: metasRange(t, checkpoint+1, end)}
	installFakeSource(svc, backend)

	var folded []int64
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		folded = append(folded, bundle.LedgerSeq)
		return nil
	}
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatalf("runReplayCDP: %v", err)
	}
	if restoreAt != cursor {
		t.Fatalf("checkpoint restored at/before %d, want the cursor %d", restoreAt, cursor)
	}
	want := []int64{91, 92, 93, 94, 95}
	if fmt.Sprint(folded) != fmt.Sprint(want) {
		t.Fatalf("resumed fold %v, want %v (checkpoint+1 onward)", folded, want)
	}
	for _, seq := range backend.getCalls {
		if seq <= uint32(checkpoint) {
			t.Fatalf("committed ledger %d was re-fetched after checkpoint %d", seq, checkpoint)
		}
	}
}

// A resume with a cursor but no complete checkpoint hydrates config-class
// state and prior positions from gold, then starts at cursor+1.
func TestCDPReplayResumeWithoutCheckpointSeedsFromGold(t *testing.T) {
	t.Parallel()
	const cursor, end = int64(100), int64(102)
	svc := cdpReplayService(t, 0, end, 4)
	svc.cursorStartFn = func(ctx context.Context) (int64, bool, error) {
		return cursor, true, nil
	}
	svc.restoreCheckpointFn = func(ctx context.Context, atOrBefore int64) (int64, bool, error) {
		return 0, false, nil
	}
	var seededAt int64
	svc.seedResumeStateFn = func(ctx context.Context, c int64) error {
		seededAt = c
		return nil
	}
	installFakeSource(svc, &fakeCDPBackend{metas: metasRange(t, cursor+1, end)})

	var folded []int64
	svc.handleBundlePre = func(ctx context.Context, bundle *db.RawLedgerBundle, pre *predecodedLedger) error {
		folded = append(folded, bundle.LedgerSeq)
		return nil
	}
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatalf("runReplayCDP: %v", err)
	}
	if seededAt != cursor {
		t.Fatalf("resume state seeded at %d, want the cursor %d", seededAt, cursor)
	}
	want := []int64{101, 102}
	if fmt.Sprint(folded) != fmt.Sprint(want) {
		t.Fatalf("resumed fold %v, want %v", folded, want)
	}
}

// A cursor already past the pinned end completes without opening the source.
func TestCDPReplayAlreadyCompleteOpensNoSource(t *testing.T) {
	t.Parallel()
	svc := cdpReplayService(t, 0, 50, 4)
	svc.cursorStartFn = func(ctx context.Context) (int64, bool, error) {
		return 60, true, nil
	}
	svc.restoreCheckpointFn = func(ctx context.Context, atOrBefore int64) (int64, bool, error) {
		return 55, true, nil
	}
	sourceOpened := false
	svc.OpenCDPSource = func(ctx context.Context, cfg *config.RelayConfig) (*CDPSource, error) {
		sourceOpened = true
		return &CDPSource{}, nil
	}
	if err := svc.runReplayCDP(context.Background()); err != nil {
		t.Fatalf("runReplayCDP: %v", err)
	}
	if sourceOpened {
		t.Fatal("an already-complete range must not open the CDP source")
	}
}

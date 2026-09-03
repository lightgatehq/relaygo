package orion

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

const testToken = "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75"

type stubResolver struct {
	calls   int
	answers []struct {
		decimals int16
		err      error
	}
}

func (s *stubResolver) ResolveDecimals(context.Context, string) (int16, error) {
	i := s.calls
	s.calls++
	if i >= len(s.answers) {
		i = len(s.answers) - 1
	}
	return s.answers[i].decimals, s.answers[i].err
}

// Memoize must never let a cache hide a failure, and never turn one into a
// value. A lookup that failed is not an answer: the row it was for stays
// unwritten, and a later attempt is free to succeed. Only real answers are
// remembered, because decimals do not change for a deployed token.
//
// Reading a failure: a nil error on the first call means a failure was cached
// as a value — the worst outcome, because the registry would then carry a
// fabricated scale. A third inner call means successes are not being cached,
// which turns a backfill into one RPC round trip per reserve per ledger.
func TestMemoizeCachesAnswersNotFailures(t *testing.T) {
	t.Parallel()

	inner := &stubResolver{answers: []struct {
		decimals int16
		err      error
	}{
		{0, errors.New("rpc unreachable")},
		{18, nil},
	}}
	resolver := Memoize(inner)

	if _, err := resolver.ResolveDecimals(context.Background(), testToken); err == nil {
		t.Fatal("a failed lookup must surface as a failure, not a cached value")
	}

	got, err := resolver.ResolveDecimals(context.Background(), testToken)
	if err != nil || got != 18 {
		t.Fatalf("retry after failure = %d, %v; want 18, nil", got, err)
	}

	got, err = resolver.ResolveDecimals(context.Background(), testToken)
	if err != nil || got != 18 {
		t.Fatalf("cached lookup = %d, %v; want 18, nil", got, err)
	}
	if inner.calls != 2 {
		t.Fatalf("inner resolver called %d times; want 2 (the failure, then the answer)", inner.calls)
	}
}

// rpcStub answers simulateTransaction with `called` and getLedgerEntries with a
// Wasm-token instance whose METADATA decimal is `witnessed`.
func rpcStub(t *testing.T, called, witnessed uint32) *SorobanDecimalsResolver {
	t.Helper()
	mustB64 := func(v any) string {
		s, err := xdr.MarshalBase64(v)
		if err != nil {
			t.Fatalf("marshal fixture: %v", err)
		}
		return s
	}
	u32 := func(n uint32) xdr.ScVal {
		v := xdr.Uint32(n)
		return xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &v}
	}
	sym := func(s string) xdr.ScVal {
		v := xdr.ScSymbol(s)
		return xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &v}
	}
	metadata := &xdr.ScMap{{Key: sym("decimal"), Val: u32(witnessed)}}
	storage := &xdr.ScMap{{
		Key: sym("METADATA"),
		Val: xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &metadata},
	}}
	instance := xdr.ScContractInstance{
		Executable: xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableWasm, WasmHash: &xdr.Hash{}},
		Storage:    storage,
	}
	entry := xdr.LedgerEntryData{
		Type: xdr.LedgerEntryTypeContractData,
		ContractData: &xdr.ContractDataEntry{
			Contract:   xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &xdr.ContractId{}},
			Key:        xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance},
			Durability: xdr.ContractDataDurabilityPersistent,
			Val:        xdr.ScVal{Type: xdr.ScValTypeScvContractInstance, Instance: &instance},
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "simulateTransaction":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"results":[{"xdr":"` + mustB64(u32(called)) + `"}]}}`))
		case "getLedgerEntries":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"entries":[{"xdr":"` + mustB64(entry) + `"}]}}`))
		default:
			http.Error(w, "unexpected method", http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	return &SorobanDecimalsResolver{Endpoint: server.URL, HTTP: server.Client()}
}

// The resolver reports what the contract says, whatever that is — the whole
// point of reading it rather than assuming. An 18-decimal token must come back
// as 18; the old code would have called it 7 and mis-scaled every USD figure
// derived from it by 10^11.
func TestSorobanDecimalsResolverReportsTheContractsAnswer(t *testing.T) {
	t.Parallel()

	got, err := rpcStub(t, 18, 18).ResolveDecimals(context.Background(), testToken)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got != 18 {
		t.Fatalf("decimals = %d; want 18 (a fabricated default would say 7)", got)
	}
}

// When the two reads disagree the token is not what either of them thinks, and
// that is exactly when a guess does the most damage. The resolver refuses, and
// the caller's refusal path leaves the asset unregistered.
func TestSorobanDecimalsResolverRefusesOnDisagreement(t *testing.T) {
	t.Parallel()

	if got, err := rpcStub(t, 18, 6).ResolveDecimals(context.Background(), testToken); err == nil {
		t.Fatalf("disagreeing reads resolved to %d; want a refusal", got)
	}
}

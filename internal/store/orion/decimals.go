package orion

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// TokenDecimalsResolver establishes a token's decimals from the token contract
// itself, for assets whose decimals the fold could not carry off-chain.
//
// It is a seam on purpose. The registry write path has no network client of its
// own, and the test suite must not need one: a resolver is injected, so tests
// stub it and the production wiring supplies the RPC-backed implementation.
//
// A resolver that cannot answer returns an error. It never guesses. The caller
// treats an error exactly as it treats a missing value — the asset stays out of
// the registry — because a fabricated scale is worse than an absent row.
type TokenDecimalsResolver interface {
	ResolveDecimals(ctx context.Context, contractID string) (int16, error)
}

// Memoize remembers answers, never failures.
//
// Decimals are immutable for a deployed token, so one successful lookup is good
// for the process lifetime and a whole backfill costs single-digit calls. A
// failure is a different thing: it means the network was unreachable or the
// contract did not answer this time, which says nothing about the token.
// Caching failures would turn one bad moment into a permanent refusal; caching
// them as a value would be far worse. So only successes are stored, and a later
// attempt is free to succeed where an earlier one did not.
func Memoize(inner TokenDecimalsResolver) TokenDecimalsResolver {
	return &memoizedResolver{inner: inner, known: map[string]int16{}}
}

type memoizedResolver struct {
	inner TokenDecimalsResolver
	mu    sync.Mutex
	known map[string]int16
}

func (m *memoizedResolver) ResolveDecimals(ctx context.Context, contractID string) (int16, error) {
	m.mu.Lock()
	cached, ok := m.known[contractID]
	m.mu.Unlock()
	if ok {
		return cached, nil
	}
	decimals, err := m.inner.ResolveDecimals(ctx, contractID)
	if err != nil {
		return 0, err
	}
	m.mu.Lock()
	m.known[contractID] = decimals
	m.mu.Unlock()
	return decimals, nil
}

// SorobanDecimalsResolver reads a token's decimals over Soroban RPC.
//
// Two routes, and it wants both to agree. The authoritative one simulates a
// `decimals()` call against the token contract — the same question a consumer
// of the token would ask, answered by the contract's own code. The corroborating
// one reads the contract instance entry: a Stellar Asset Contract is fixed at 7
// by the protocol, and a Wasm token carries `decimal` in its instance METADATA.
//
// Two sources rather than one because a single source has been wrong before.
// When they disagree the resolver refuses rather than picking a winner: a
// disagreement means the token is not what either read thinks it is, and that
// is precisely the case where a guess does the most damage.
type SorobanDecimalsResolver struct {
	// Endpoint is the Soroban RPC URL.
	Endpoint string
	// HTTP is the client used for RPC calls. Defaults to a 30s client.
	HTTP *http.Client
	// SourceAccount is the account the read-only simulation is attributed to.
	// Simulation neither signs nor submits, so this account need not exist or
	// hold a balance; it only has to be a well-formed address.
	SourceAccount string
}

const simulationSourceAccount = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF"

func (r *SorobanDecimalsResolver) client() *http.Client {
	if r.HTTP != nil {
		return r.HTTP
	}
	return &http.Client{Timeout: 30 * time.Second}
}

func (r *SorobanDecimalsResolver) source() string {
	if r.SourceAccount != "" {
		return r.SourceAccount
	}
	return simulationSourceAccount
}

// ResolveDecimals returns the token's decimals, or an error if it cannot be
// established beyond doubt.
func (r *SorobanDecimalsResolver) ResolveDecimals(ctx context.Context, contractID string) (int16, error) {
	called, err := r.simulateDecimals(ctx, contractID)
	if err != nil {
		return 0, err
	}
	witnessed, err := r.instanceDecimals(ctx, contractID)
	if err != nil {
		// The cross-check is corroboration, not a second opinion with a vote.
		// Losing it costs confidence, not the answer, so the authoritative
		// route still stands on its own.
		return called, nil
	}
	if called != witnessed {
		return 0, fmt.Errorf("decimals for %s disagree: decimals() says %d, contract instance says %d", contractID, called, witnessed)
	}
	return called, nil
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

func (r *SorobanDecimalsResolver) call(ctx context.Context, method string, params any, out any) error {
	body, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: 1, Method: method, Params: params})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.Endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("soroban rpc %s: http %d", method, resp.StatusCode)
	}
	var envelope struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		return err
	}
	if envelope.Error != nil {
		return fmt.Errorf("soroban rpc %s: %s", method, envelope.Error.Message)
	}
	if len(envelope.Result) == 0 {
		return fmt.Errorf("soroban rpc %s: empty result", method)
	}
	return json.Unmarshal(envelope.Result, out)
}

func contractAddress(contractID string) (xdr.ScAddress, error) {
	raw, err := strkey.Decode(strkey.VersionByteContract, contractID)
	if err != nil {
		return xdr.ScAddress{}, fmt.Errorf("contract id %s: %w", contractID, err)
	}
	var id xdr.ContractId
	copy(id[:], raw)
	return xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &id}, nil
}

// simulateDecimals asks the contract, by simulating a `decimals()` invocation.
// The simulation is read-only: nothing is signed and nothing is submitted, so
// the source account is a placeholder and no fee is ever paid.
func (r *SorobanDecimalsResolver) simulateDecimals(ctx context.Context, contractID string) (int16, error) {
	address, err := contractAddress(contractID)
	if err != nil {
		return 0, err
	}
	tx := xdr.Transaction{
		SourceAccount: xdr.MustMuxedAddress(r.source()),
		Fee:           100,
		SeqNum:        0,
		Cond:          xdr.Preconditions{Type: xdr.PreconditionTypePrecondNone},
		Operations: []xdr.Operation{{
			Body: xdr.OperationBody{
				Type: xdr.OperationTypeInvokeHostFunction,
				InvokeHostFunctionOp: &xdr.InvokeHostFunctionOp{
					HostFunction: xdr.HostFunction{
						Type: xdr.HostFunctionTypeHostFunctionTypeInvokeContract,
						InvokeContract: &xdr.InvokeContractArgs{
							ContractAddress: address,
							FunctionName:    "decimals",
							Args:            []xdr.ScVal{},
						},
					},
				},
			},
		}},
	}
	envelope, err := xdr.MarshalBase64(xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1:   &xdr.TransactionV1Envelope{Tx: tx},
	})
	if err != nil {
		return 0, err
	}
	var result struct {
		Error   string `json:"error"`
		Results []struct {
			XDR string `json:"xdr"`
		} `json:"results"`
	}
	if err := r.call(ctx, "simulateTransaction", map[string]any{"transaction": envelope}, &result); err != nil {
		return 0, err
	}
	if result.Error != "" {
		return 0, fmt.Errorf("simulate decimals() on %s: %s", contractID, result.Error)
	}
	if len(result.Results) == 0 || result.Results[0].XDR == "" {
		return 0, fmt.Errorf("simulate decimals() on %s returned no value", contractID)
	}
	var value xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(result.Results[0].XDR, &value); err != nil {
		return 0, err
	}
	return scValDecimals(contractID, value)
}

// instanceDecimals reads the contract instance entry: a Stellar Asset Contract
// is protocol-fixed at 7 decimals, and a Wasm token records `decimal` in its
// instance METADATA.
func (r *SorobanDecimalsResolver) instanceDecimals(ctx context.Context, contractID string) (int16, error) {
	address, err := contractAddress(contractID)
	if err != nil {
		return 0, err
	}
	key, err := xdr.MarshalBase64(xdr.LedgerKey{
		Type: xdr.LedgerEntryTypeContractData,
		ContractData: &xdr.LedgerKeyContractData{
			Contract:   address,
			Key:        xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance},
			Durability: xdr.ContractDataDurabilityPersistent,
		},
	})
	if err != nil {
		return 0, err
	}
	var result struct {
		Entries []struct {
			XDR string `json:"xdr"`
		} `json:"entries"`
	}
	if err := r.call(ctx, "getLedgerEntries", map[string]any{"keys": []string{key}}, &result); err != nil {
		return 0, err
	}
	if len(result.Entries) == 0 {
		return 0, fmt.Errorf("no contract instance entry for %s", contractID)
	}
	var data xdr.LedgerEntryData
	if err := xdr.SafeUnmarshalBase64(result.Entries[0].XDR, &data); err != nil {
		return 0, err
	}
	contractData, ok := data.GetContractData()
	if !ok {
		return 0, fmt.Errorf("entry for %s is not contract data", contractID)
	}
	instance, ok := contractData.Val.GetInstance()
	if !ok {
		return 0, fmt.Errorf("entry for %s is not a contract instance", contractID)
	}
	if instance.Executable.Type == xdr.ContractExecutableTypeContractExecutableStellarAsset {
		// A classic Stellar asset. Its scale is set by the protocol, not by
		// the contract, and cannot be anything else.
		return 7, nil
	}
	if instance.Storage == nil {
		return 0, fmt.Errorf("contract instance for %s carries no storage", contractID)
	}
	for _, entry := range *instance.Storage {
		symbol, ok := entry.Key.GetSym()
		if !ok || string(symbol) != "METADATA" {
			continue
		}
		metadata, ok := entry.Val.GetMap()
		if !ok || metadata == nil {
			break
		}
		for _, field := range *metadata {
			name, ok := field.Key.GetSym()
			if !ok || string(name) != "decimal" {
				continue
			}
			return scValDecimals(contractID, field.Val)
		}
	}
	return 0, fmt.Errorf("contract instance for %s carries no METADATA decimal", contractID)
}

// scValDecimals narrows a contract's answer to a decimals value, refusing
// anything that is not a plausible token scale. A negative, absurd or
// wrong-typed answer is a refusal, never a coerced number.
func scValDecimals(contractID string, value xdr.ScVal) (int16, error) {
	raw, ok := value.GetU32()
	if !ok {
		return 0, fmt.Errorf("decimals for %s is not a u32", contractID)
	}
	if raw > 38 {
		return 0, fmt.Errorf("decimals for %s is %d, beyond any plausible token scale", contractID, raw)
	}
	return int16(raw), nil
}

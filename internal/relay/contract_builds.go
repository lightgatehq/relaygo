package relay

import (
	"context"
	"fmt"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/orion/lightgate-relay/internal/relay/state"
)

// Verified builds.
//
// The version gate refuses a write to a contract whose build is not verified
// (see the lidapters versions package). A build is verified by the contract's
// instance write inside the fold, and then carried: in the fold state, in
// fold checkpoints and chunk seeds, and in the relay_contract_builds table,
// which a restart hydrates from. A contract whose instance was last written
// before the relay started folding it has no build yet; its first write
// refuses as missing_version and holds the protocol.
//
// A BuildSeeder closes that gap from outside the fold: it reads the
// contract's instance as a ledger entry and returns its build, but only when
// the entry was last modified at or before the ledger being folded. The
// instance has not changed since, so it is the instance in force at that
// ledger. A newer entry says nothing about the ledger being folded, and the
// contract stays unverified. A seeded build passes the same gate as any other
// and is persisted with the ledger, so it is read once per contract.

// BuildSeeder reads the build each contract runs as of ledger. It returns
// only the contracts it could establish; the rest stay unverified.
type BuildSeeder interface {
	SeedBuilds(ctx context.Context, contracts []string, ledger int64) (versions.Builds, error)
}

// ledgerEntryBuildSeeder seeds builds from a GetLedgerEntries endpoint.
type ledgerEntryBuildSeeder struct {
	client LedgerEntriesClient
}

// NewLedgerEntryBuildSeeder seeds builds from a Stellar RPC (or any
// GetLedgerEntries-serving) endpoint.
func NewLedgerEntryBuildSeeder(client LedgerEntriesClient) BuildSeeder {
	return &ledgerEntryBuildSeeder{client: client}
}

const maxLedgerEntryKeys = 200

func (s *ledgerEntryBuildSeeder) SeedBuilds(ctx context.Context, contracts []string, ledger int64) (versions.Builds, error) {
	out := versions.Builds{}
	asked := make(map[string]struct{}, len(contracts))
	for _, id := range contracts {
		asked[id] = struct{}{}
	}
	for start := 0; start < len(contracts); start += maxLedgerEntryKeys {
		end := min(start+maxLedgerEntryKeys, len(contracts))
		keys := make([]string, 0, end-start)
		for _, id := range contracts[start:end] {
			key, err := contractInstanceLedgerKey(id)
			if err != nil {
				return nil, err
			}
			keys = append(keys, key)
		}
		resp, err := s.client.GetLedgerEntries(ctx, protocol.GetLedgerEntriesRequest{Keys: keys})
		if err != nil {
			return nil, fmt.Errorf("read contract instances: %w", err)
		}
		// The entries are as of the endpoint's latest ledger. Behind the
		// ledger being folded, they say nothing about it: an instance may
		// have changed in between.
		if int64(resp.LatestLedger) < ledger {
			return nil, fmt.Errorf("read contract instances: endpoint latest ledger %d is behind ledger %d", resp.LatestLedger, ledger)
		}
		for _, entry := range resp.Entries {
			if entry.DataXDR == "" || int64(entry.LastModifiedLedger) > ledger {
				continue
			}
			var data xdr.LedgerEntryData
			if err := xdr.SafeUnmarshalBase64(entry.DataXDR, &data); err != nil {
				return nil, fmt.Errorf("decode contract instance entry: %w", err)
			}
			cd, ok := data.GetContractData()
			if !ok || cd.Key.Type != xdr.ScValTypeScvLedgerKeyContractInstance {
				continue
			}
			cid, ok := cd.Contract.GetContractId()
			if !ok {
				continue
			}
			id, err := strkey.Encode(strkey.VersionByteContract, cid[:])
			if err != nil {
				return nil, err
			}
			if _, ok := asked[id]; !ok {
				// Only the contracts asked for: an entry the endpoint
				// returns for any other key says nothing here.
				continue
			}
			raw, err := xdr.MarshalBase64(cd.Val)
			if err != nil {
				return nil, err
			}
			exec := versions.ExecutableOf(raw)
			if exec == "" {
				continue
			}
			out[id] = bindings.ContractBuild{Executable: string(exec), Ledger: int64(entry.LastModifiedLedger)}
		}
	}
	return out, nil
}

// seedUnverifiedBuilds asks the seeder for the builds of the contracts this
// ledger writes to that have none, and carries what it returns into the
// registration's prior state. It returns the build records to persist with
// the ledger. Without a seeder it does nothing: those writes refuse.
func (s *Service) seedUnverifiedBuilds(ctx context.Context, reg *AdapterRegistration, changes []bindings.ContractDataChange, ledger int64) ([]bindings.ConfigRecord, error) {
	if s.BuildSeeder == nil || reg.Projector == nil || reg.Projector.Gate() == nil {
		return nil, nil
	}
	ids := reg.Projector.UnverifiedContracts(reg.priorState, changes)
	if len(ids) == 0 {
		return nil, nil
	}
	seeded, err := s.seedWithRetry(ctx, ids, ledger)
	if err != nil {
		// The endpoint is down or behind. Nothing is seeded: the writes
		// refuse as missing builds and hold this protocol alone; the other
		// protocols keep folding, and the catch-up on the next start seeds
		// again.
		if s.Logger != nil {
			s.Logger.Warn("contract build seeding failed; the writes refuse as missing builds",
				"adapter", reg.AdapterID, "ledger", ledger, "contracts", len(ids), "error", err)
		}
		return nil, nil
	}
	if len(seeded) == 0 {
		return nil, nil
	}
	var prior versions.Builds
	next := bindings.LedgerState{}
	if reg.priorState != nil {
		next = *reg.priorState
		prior = reg.priorState.Builds
	}
	merged := make(versions.Builds, len(prior)+len(seeded))
	for id, b := range prior {
		merged[id] = b
	}
	for id, b := range seeded {
		merged[id] = b
	}
	next.Builds = merged
	reg.priorState = &next
	if s.Logger != nil {
		s.Logger.Info("seeded contract builds from ledger entries", "adapter", reg.AdapterID, "ledger", ledger, "contracts", len(seeded))
	}
	return state.BuildRecords(reg.Projector.Gate().Protocol(), prior, merged, ledger), nil
}

// seedRetryDelays are the waits between seeding attempts: a transient
// endpoint error is retried before the protocol is left to refuse.
var seedRetryDelays = []time.Duration{200 * time.Millisecond, time.Second, 3 * time.Second}

// seedWithRetry calls the seeder, retrying a failed call after each of
// seedRetryDelays.
func (s *Service) seedWithRetry(ctx context.Context, ids []string, ledger int64) (versions.Builds, error) {
	seeded, err := s.BuildSeeder.SeedBuilds(ctx, ids, ledger)
	for _, d := range seedRetryDelays {
		if err == nil || ctx.Err() != nil {
			break
		}
		if serr := sleepContext(ctx, d); serr != nil {
			return nil, err
		}
		seeded, err = s.BuildSeeder.SeedBuilds(ctx, ids, ledger)
	}
	return seeded, err
}

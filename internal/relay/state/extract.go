package state

import (
	"crypto/sha256"
	"fmt"
	"io"
	"time"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	stellar_ingest "github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// ExtractContractDataChanges turns one ledger's raw close-meta into the
// protocol-agnostic []bindings.ContractDataChange seam that a ProtocolAdapter
// folds into typed state.
//
// This extract stays protocol-agnostic in relay; it knows nothing about any
// particular protocol's contracts or schema. Protocol decode lives in lidapters
// (ProtocolAdapter.DecodeState); the relay's projector calls extract, filters by
// adapter.OwnsContract, then hands the owned changes to DecodeState. Keeping the
// extract here (not in an adapter) means a new protocol reuses it unchanged.
//
// Liveness is computed from THREE sources that the change reader alone does not
// cover. (a) The LedgerEntryChange stream (Created/Updated/Restored = live,
// Removed = dead) — what the old code used. (b) EvictedLedgerKeys(): evictions are
// network-level and are NOT in the change stream (CAP-0062 / Protocol 23), so an
// evicted entry would otherwise stay Live=true forever — the latent bug this
// closes. (c) TtlEntry changes: liveness is a separate TTL ledger entry, not a
// flag on the data entry; an entry whose LiveUntilLedgerSeq has lapsed is dead.
//
// The returned close time is the ledger's own close timestamp from the meta —
// fold input a time-dependent decode (the oracle-aggregators' MaxAge staleness
// window) consumes via bindings.CloseTimeStateDecoder. It is decoded here, in
// the one place the LedgerCloseMeta is already unmarshaled, so the projector
// never parses the meta twice.
func ExtractContractDataChanges(networkPassphrase string, rawMeta []byte) ([]bindings.ContractDataChange, time.Time, error) {
	var lcm xdr.LedgerCloseMeta
	if err := xdr.SafeUnmarshal(rawMeta, &lcm); err != nil {
		return nil, time.Time{}, fmt.Errorf("decode LedgerCloseMeta: %w", err)
	}
	return ExtractContractDataChangesFromLedgerCloseMeta(networkPassphrase, lcm)
}

// ExtractContractDataChangesFromLedgerCloseMeta reuses a caller-decoded close
// meta so event extraction, discovery, and state projection share one XDR decode.
func ExtractContractDataChangesFromLedgerCloseMeta(networkPassphrase string, lcm xdr.LedgerCloseMeta) ([]bindings.ContractDataChange, time.Time, error) {
	ledgerSeq := lcm.LedgerSequence()
	closeTime := time.Unix(lcm.LedgerCloseTime(), 0).UTC()

	// (a) Read the side-channel of network-level evictions. These keys are absent
	// from the LedgerEntryChange stream, so the change reader can never report them
	// dead on its own — the root cause of the latent bug.
	evictedKeys, err := lcm.EvictedLedgerKeys()
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("read evicted ledger keys: %w", err)
	}
	evictedHashes, evictedContractData, err := foldEvictedKeys(evictedKeys)
	if err != nil {
		return nil, time.Time{}, err
	}

	reader, err := stellar_ingest.NewLedgerChangeReaderFromLedgerCloseMeta(networkPassphrase, lcm)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("build ledger change reader: %w", err)
	}
	defer reader.Close()

	// First pass: collect contract_data changes and, separately, the TTL liveness
	// map. A LedgerEntryTypeTtl change carries LiveUntilLedgerSeq keyed by the hash
	// of the governed entry's ledger key; we fold it in a second pass because the
	// TTL change may be read before or after its data entry.
	var dataChanges []pendingChange
	ttlByKeyHash := map[xdr.Hash]xdr.Uint32{}

	for {
		change, err := reader.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, time.Time{}, fmt.Errorf("read ledger change: %w", err)
		}
		switch change.Type {
		case xdr.LedgerEntryTypeContractData:
			pc, ok, err := pendingFromChange(change)
			if err != nil {
				return nil, time.Time{}, err
			}
			if ok {
				dataChanges = append(dataChanges, pc)
			}
		case xdr.LedgerEntryTypeTtl:
			// (c) Fold the TtlEntry into the liveness map. We do NOT emit the TTL
			// entry itself as a contract_data change; it only annotates the data
			// entry it governs (TtlEntry.KeyHash == sha256 of that entry's key).
			if hash, liveUntil, ok := ttlFromChange(change); ok {
				ttlByKeyHash[hash] = liveUntil
			}
		}
	}

	out := make([]bindings.ContractDataChange, 0, len(dataChanges)+len(evictedContractData))
	seen := make(map[xdr.Hash]struct{}, len(dataChanges))
	for _, pc := range dataChanges {
		seen[pc.keyHash] = struct{}{}
		cdc := pc.cdc
		// (b) A key present in the change stream may ALSO be evicted in the same
		// ledger — eviction wins over the change-type liveness.
		if _, evicted := evictedHashes[pc.keyHash]; evicted {
			cdc.Live = false
			cdc.ValueXDR = nil
		}
		// (c) Annotate TTL liveness. LiveUntilLedgerSeq < ledgerSeq is dead.
		if liveUntil, ok := ttlByKeyHash[pc.keyHash]; ok {
			lu := uint32(liveUntil)
			cdc.LiveUntilLedgerSeq = &lu
			if lu < ledgerSeq {
				cdc.Live = false
			}
		}
		out = append(out, cdc)
	}

	// (b) Synthesize a dead change for every evicted contract_data key that did NOT
	// appear in the change stream. Without this an entry evicted at the network
	// level is invisible to the fold and lingers as Live=true downstream — the exact
	// failure mode the eviction golden fixture pins.
	for _, ev := range evictedContractData {
		if _, ok := seen[ev.keyHash]; ok {
			continue
		}
		out = append(out, ev.cdc)
	}

	return out, closeTime, nil
}

// pendingChange pairs a decoded contract_data change with the hash of its full
// ledger key (the TtlEntry.KeyHash / evicted-key form) used for eviction and TTL
// cross-referencing.
type pendingChange struct {
	keyHash xdr.Hash
	cdc     bindings.ContractDataChange
}

func pendingFromChange(change stellar_ingest.Change) (pendingChange, bool, error) {
	var src *xdr.LedgerEntry
	live := true
	switch change.ChangeType {
	case xdr.LedgerEntryChangeTypeLedgerEntryCreated,
		xdr.LedgerEntryChangeTypeLedgerEntryUpdated,
		xdr.LedgerEntryChangeTypeLedgerEntryRestored:
		if change.Post == nil {
			return pendingChange{}, false, nil
		}
		src = change.Post
	case xdr.LedgerEntryChangeTypeLedgerEntryRemoved:
		if change.Pre == nil {
			return pendingChange{}, false, nil
		}
		src = change.Pre
		live = false
	default:
		return pendingChange{}, false, nil
	}

	entry, ok := src.Data.GetContractData()
	if !ok {
		return pendingChange{}, false, nil
	}

	cdc, err := contractDataChange(entry, change.ChangeType.String(), live)
	if err != nil {
		return pendingChange{}, false, err
	}
	cdc.LastModifiedLedger = uint32(src.LastModifiedLedgerSeq)

	keyHash, err := ledgerKeyHash(src)
	if err != nil {
		return pendingChange{}, false, err
	}
	return pendingChange{keyHash: keyHash, cdc: cdc}, true, nil
}

// contractDataChange builds the agnostic seam type from a contract_data entry.
// When the entry is not live the value is omitted (nil) — a dead entry carries no
// state.
func contractDataChange(entry xdr.ContractDataEntry, changeType string, live bool) (bindings.ContractDataChange, error) {
	contractID, err := entry.Contract.String()
	if err != nil {
		return bindings.ContractDataChange{}, fmt.Errorf("encode contract id: %w", err)
	}
	keyXDR, err := xdr.MarshalBase64(entry.Key)
	if err != nil {
		return bindings.ContractDataChange{}, fmt.Errorf("marshal contract-data key xdr: %w", err)
	}

	var valueXDR *string
	if live {
		encoded, err := xdr.MarshalBase64(entry.Val)
		if err != nil {
			return bindings.ContractDataChange{}, fmt.Errorf("marshal contract-data value xdr: %w", err)
		}
		valueXDR = &encoded
	}

	return bindings.ContractDataChange{
		ContractID: contractID,
		KeyXDR:     keyXDR,
		ValueXDR:   valueXDR,
		Durability: entry.Durability.String(),
		ChangeType: changeType,
		Live:       live,
	}, nil
}

func ttlFromChange(change stellar_ingest.Change) (xdr.Hash, xdr.Uint32, bool) {
	src := change.Post
	if src == nil {
		src = change.Pre
	}
	if src == nil {
		return xdr.Hash{}, 0, false
	}
	ttl, ok := src.Data.GetTtl()
	if !ok {
		return xdr.Hash{}, 0, false
	}
	return ttl.KeyHash, ttl.LiveUntilLedgerSeq, true
}

// foldEvictedKeys returns the set of key hashes that were evicted plus a
// synthesizable dead change for each evicted contract_data key. A LedgerEntryTypeTtl
// evicted key already carries its hash; a contract_data evicted key is hashed the
// same way the change reader hashes it (sha256 of the ledger key) so both forms
// collapse to the same hash for the same underlying entry.
func foldEvictedKeys(keys []xdr.LedgerKey) (map[xdr.Hash]struct{}, []pendingChange, error) {
	hashes := make(map[xdr.Hash]struct{}, len(keys))
	var synthesized []pendingChange
	for _, key := range keys {
		switch key.Type {
		case xdr.LedgerEntryTypeTtl:
			if key.Ttl != nil {
				hashes[key.Ttl.KeyHash] = struct{}{}
			}
		case xdr.LedgerEntryTypeContractData:
			hash, err := ledgerKeyHashOf(key)
			if err != nil {
				return nil, nil, err
			}
			hashes[hash] = struct{}{}
			if key.ContractData == nil {
				continue
			}
			cd := key.ContractData
			contractID, err := cd.Contract.String()
			if err != nil {
				return nil, nil, fmt.Errorf("encode evicted contract id: %w", err)
			}
			keyXDR, err := xdr.MarshalBase64(cd.Key)
			if err != nil {
				return nil, nil, fmt.Errorf("marshal evicted contract-data key xdr: %w", err)
			}
			synthesized = append(synthesized, pendingChange{
				keyHash: hash,
				cdc: bindings.ContractDataChange{
					ContractID: contractID,
					KeyXDR:     keyXDR,
					ValueXDR:   nil,
					Durability: cd.Durability.String(),
					ChangeType: "evicted",
					Live:       false,
				},
			})
		default:
			b, err := key.MarshalBinary()
			if err != nil {
				return nil, nil, fmt.Errorf("marshal evicted key: %w", err)
			}
			hashes[sha256.Sum256(b)] = struct{}{}
		}
	}
	return hashes, synthesized, nil
}

func ledgerKeyHash(entry *xdr.LedgerEntry) (xdr.Hash, error) {
	key, err := entry.LedgerKey()
	if err != nil {
		return xdr.Hash{}, fmt.Errorf("derive ledger key: %w", err)
	}
	return ledgerKeyHashOf(key)
}

func ledgerKeyHashOf(key xdr.LedgerKey) (xdr.Hash, error) {
	b, err := key.MarshalBinary()
	if err != nil {
		return xdr.Hash{}, fmt.Errorf("marshal ledger key: %w", err)
	}
	return sha256.Sum256(b), nil
}

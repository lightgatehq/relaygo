// Package state is the silver layer: the protocol-agnostic core that turns
// a bronze LedgerCloseMeta into the next in-memory LedgerState. extract.go
// pulls the contract_data deltas out of the close meta — including the
// eviction/TTL and CAP-0062 evicted-key side channels — and projector.go
// drives a single injected protocol adapter over those deltas as a pure
// reducer: prior state in, next state out, no hidden scratch, so two runs
// over the same bronze are byte-identical. Nothing here touches a database;
// silver exists only in process memory between bronze and gold.
package state

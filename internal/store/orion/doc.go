// Package orion is the gold store: every write the relay makes to the
// served read-model goes through here, and nothing else in the relay
// speaks SQL to gold.
//
// The contract that shapes the package: gold advances one ledger at a
// time, atomically. PersistLedgers commits a batch of per-ledger row sets
// together with the fold cursor in a single transaction, so a reader (or a
// restarted relay) never observes gold mid-ledger. Everything else is
// support around that spine:
//
//   - store.go — the row-set writers (positions, activities, snapshots,
//     contracts) and the normalization allow-lists that guard gold's
//     Postgres enums.
//   - vector_persist.go — the batched, column-vector INSERT path the
//     high-volume tables use; semantically identical to the row-at-a-time
//     writers, kept in lock-step by the chunk-parity tests.
//   - config.go / configschema.go — adapter-declared config tables:
//     the registry maps a ConfigRecord kind to a physical table rendered
//     from the adapter's schema.
//   - discovery.go — the discovered_contracts registry (factory finds,
//     operator ratification state).
//   - position_current.go / position_entries.go — the current-view
//     maintenance for positions and raw Positions-entry spans.
//   - fold_checkpoint.go — chunked-replay checkpoints.
//   - chunk_repair.go — the scoped orphan-sweep behind
//     WriteReprojectWithSweep.
//   - validate.go — startup schema validation against the migrations.
package orion

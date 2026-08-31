// Package relay is the fold engine: it walks the bronze ledger log in
// sequence order, projects each ledger through the registered protocol
// adapters, and commits the resulting read-model rows to gold — one atomic
// batch per ledger, cursor included, so gold is always consistent at a
// single ledger boundary.
//
// The room layout, in the order a ledger travels through it:
//
//   - service.go — the orchestrator. Owns the fold loop, the run modes
//     (live tail, bounded replay), cold-start seeding, and the flush that
//     turns per-ledger outputs into batched gold commits.
//   - registry.go — the protocol roster. Wires each lidapters adapter
//     (blend, aquarius, soroswap, fxdao) to its contract set, config
//     schema, and gold persistence hooks; the rest of the engine only ever
//     iterates registrations.
//   - decode_ahead.go — the read side. Prefetches and decodes bronze
//     raw_meta ahead of the fold cursor so XDR decode overlaps persistence.
//   - emission.go / amm_emission.go / vault_emission.go — the per-protocol
//     emission passes that diff prior and next state into gold row sets
//     (positions, activities, tombstones) for lending, AMM, and vault
//     shapes respectively.
//   - chunked_replay.go — bounded replay split into checkpointed chunks so
//     a long backfill survives restarts and hands over cleanly.
//   - discovery.go — factory-event contract discovery: enumerates deploys
//     from raw_meta into the gold discovered_contracts registry for
//     operator ratification.
//   - contiguity.go / fold_checkpoint.go — the safety rails: bronze
//     gap detection and fold-cursor checkpointing.
//
// Subpackages: state holds the protocol-agnostic projector core (the
// silver, in-memory LedgerState); i4 holds the cross-engine identity
// harness that proves two engines fold the same bronze to the same gold.
package relay

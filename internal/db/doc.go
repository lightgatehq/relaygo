// Package db is the bronze side of the relay's I/O: the pgx pool wrapper
// (repository.go), the raw_ledgers / raw_meta readers the fold and the
// decode-ahead prefetcher consume (raw_relay.go), and the Postgres advisory
// lock that guarantees a single fold writer per relay cursor
// (advisory_lock.go). Bronze is read-only from the relay's point of view —
// all writes to it belong to lightgate ingest.
package db

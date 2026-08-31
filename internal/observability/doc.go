// Package observability holds the relay's operational surface: the
// Prometheus metric sets (relay_metrics.go for the fold pipeline,
// ledger_coverage.go for bronze span/gap gauges), the HTTP servers that
// expose metrics and health (server.go), and nothing that participates in
// the fold itself — removing this package would change no gold byte.
package observability

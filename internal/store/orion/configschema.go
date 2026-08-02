package orion

import (
	"fmt"
	"sort"
	"strings"

	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
)

// The relay is a generic config-storage host: it renders and writes config tables
// from an adapter's declared ConfigTableSchema without importing any protocol
// package or knowing a kind's shape. Every config table shares one generic
// physical shape — entity_key + ledger + removed + payload jsonb — and the
// adapter-declared STORED generated columns expose the jsonb to SQL analytics. The
// write path only ever touches (entity_key, ledger, payload, removed); the
// generated columns populate themselves.

// configTableColumns are the fixed columns every config table carries, ahead of
// the adapter-declared generated columns.
const configFixedColumns = `    entity_key TEXT NOT NULL,
    ledger BIGINT NOT NULL,
    removed BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now()`

// RenderConfigDDL renders the CREATE TABLE / CREATE INDEX statements for the given
// config schemas. It is the single source that both the committed migration and
// its drift test derive from, so the migration provably matches the manifest. The
// output is deterministic: schemas are emitted in table-name order, columns and
// indexes in declared order. label is the migration number the header carries
// ("007" for the blend file, "022" for aquarius) — each adapter's config tables
// land in their own numbered migration.
func RenderConfigDDL(label string, schemas []bindings.ConfigTableSchema) string {
	ordered := append([]bindings.ConfigTableSchema(nil), schemas...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Table < ordered[j].Table })

	var b strings.Builder
	fmt.Fprintf(&b, "-- %s adapter config snapshots (generated from the adapter ConfigSchema manifest).\n", label)
	b.WriteString("--\n")
	b.WriteString("-- Low-frequency, adapter-owned config persisted append-on-change and reloaded\n")
	b.WriteString("-- on cold start so a relay restart resumes with its config (oracle asset->index\n")
	b.WriteString("-- map, pool/reserve config) already in place instead of folding from an empty\n")
	b.WriteString("-- prior. The relay writes only (entity_key, ledger, payload, removed); the STORED\n")
	b.WriteString("-- generated columns are a pure function of payload and back SQL analytics.\n")
	b.WriteString("--\n")
	b.WriteString("-- Regenerate with orion.RenderConfigDDL(reg.ConfigSchema()); a drift test asserts\n")
	b.WriteString("-- this file matches the live manifest. Idempotent (IF NOT EXISTS) to match the\n")
	b.WriteString("-- glob+sort+Exec migration runner.\n")

	for _, schema := range ordered {
		b.WriteString("\n")
		fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n", schema.Table)
		b.WriteString(configFixedColumns)
		for _, col := range schema.Generated {
			fmt.Fprintf(&b, ",\n    %s %s GENERATED ALWAYS AS (%s) STORED", col.Name, col.SQLType, col.Expr)
		}
		b.WriteString(",\n    PRIMARY KEY (entity_key, ledger)\n")
		b.WriteString(");\n")
		for _, col := range schema.Generated {
			fmt.Fprintf(&b, "ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s GENERATED ALWAYS AS (%s) STORED;\n", schema.Table, col.Name, col.SQLType, col.Expr)
		}
		fmt.Fprintf(&b, "CREATE INDEX IF NOT EXISTS %s_reload ON %s (entity_key, ledger DESC);\n", schema.Table, schema.Table)
		for _, idx := range schema.Indexes {
			fmt.Fprintf(&b, "CREATE INDEX IF NOT EXISTS %s ON %s (%s);\n", idx.Name, schema.Table, strings.Join(idx.Columns, ", "))
		}
		for _, view := range schema.Views {
			fmt.Fprintf(&b, "CREATE OR REPLACE VIEW %s AS\n%s;\n", view.Name, view.Body)
		}
	}
	return b.String()
}

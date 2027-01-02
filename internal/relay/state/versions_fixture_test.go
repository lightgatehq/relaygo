package state

import (
	"context"

	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/lidapters/versions"
)

// fixtureProjector folds fixtures under a cvtest gate. The fixtures start
// after the instances they write to were last written, so before each fold it
// seeds the builds those contracts run as the relay's ledger-entry seeder
// would (cvtest.Seeder).
type fixtureProjector struct{ *Projector }

func mustTestProjector(adapter bindings.ProtocolAdapter, passphrase string) fixtureProjector {
	p, err := NewProjector(adapter, cvtest.Gate(adapter.Protocol()), passphrase)
	if err != nil {
		panic(err)
	}
	return fixtureProjector{p}
}

func (f fixtureProjector) Project(prior *bindings.LedgerState, rawMeta []byte, ledgerSeq int64) (*bindings.LedgerState, error) {
	changes, _, err := f.Extract(rawMeta)
	if err != nil {
		return nil, err
	}
	if ids := f.UnverifiedContracts(prior, changes); len(ids) > 0 {
		seeded, _ := cvtest.Seeder{}.SeedBuilds(context.Background(), ids, ledgerSeq)
		next := bindings.LedgerState{}
		if prior != nil {
			next = *prior
		}
		merged := versions.Builds{}
		for id, b := range next.Builds {
			merged[id] = b
		}
		for id, b := range seeded {
			merged[id] = b
		}
		next.Builds = merged
		prior = &next
	}
	return f.Projector.Project(prior, rawMeta, ledgerSeq)
}

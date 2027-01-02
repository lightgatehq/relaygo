package relay

import (
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
	"github.com/orion/lightgate-relay/internal/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/relay/state"
)

// mustProjector builds a projector under a fixture version gate (see cvtest).
func mustProjector(adapter bindings.ProtocolAdapter, passphrase string) *state.Projector {
	p, err := state.NewProjector(adapter, cvtest.Gate(adapter.Protocol()), passphrase)
	if err != nil {
		panic(err)
	}
	return p
}

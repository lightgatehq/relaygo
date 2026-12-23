package state

import (
	"github.com/lightgatehq/lidapters/bindings"
	"github.com/orion/lightgate-relay/internal/contractversions/cvtest"
)

func mustTestProjector(adapter bindings.ProtocolAdapter, passphrase string) *Projector {
	p, err := NewProjector(adapter, cvtest.Gate(adapter.Protocol()), passphrase)
	if err != nil {
		panic(err)
	}
	return p
}

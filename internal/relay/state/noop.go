package state

import (
	"context"

	contractsv1 "github.com/daccred/lidapters/contracts/v1"
)

type NoopBlendStateReader struct{}

func (NoopBlendStateReader) ReadLedgerState(_ context.Context, _ int64) (*contractsv1.LedgerState, error) {
	return nil, nil
}

func (NoopBlendStateReader) ReadLedgerStateForEvents(_ context.Context, _ int64, _ []contractsv1.RawEventEnvelope) (*contractsv1.LedgerState, error) {
	return nil, nil
}

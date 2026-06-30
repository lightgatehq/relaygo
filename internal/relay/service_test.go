package relay

// The blend-state-coverage gate (capReplayEndLedgerToBlendState /
// capReplayEndLedgerForCoverage / liveCoverageRetryDelay) was retired in the
// in-process projector cut-over (D-04/D-06): replay folds bronze raw_meta in
// process, so there is no cross-binary checkpoint to cap against and no live
// coverage-retry to back off. Their unit tests are removed with the functions.

# Example relay configs

Reference configs for non-default relay modes. Copy one, fill the `${ENV}` placeholders and the deployed registry/network block, then pass it with `-config`.

- **relay.cdp.example.yaml** — CDP replay: bounded replay of a pinned ledger range straight from the public Stellar ledger datastore (S3), with no bronze database. Writes gold through the same ordered fold as a bronze replay.
- **relay.activity-recovery.example.yaml** — Activity-recovery: read-only activity-manifest generation over a pinned range for the `recover-activities` command; folds ledgers through the normal decoder/transform but bypasses every gold writer.

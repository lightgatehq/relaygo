#!/usr/bin/env python3
"""Generates the eviction-window retraction SQL (issue #77) from the
full-history classifier's per-row divergence records, verifying every row
against the independent engine's audit artifact before a DELETE is emitted.

This is the mechanical adjudication step: a row is only emitted for deletion
when ALL of the following hold, each recomputed here from primary artifacts
(never trusted from the classifier's own labels):

  (a) fold-only — the engine emitted NO row at that (contract, asset,
      position_type, ledger) key in its audit artifact;
  (b) exact share — the fold row's share_amount equals the engine's as-of
      (floor) share for the key exactly; only the valuation is fresher;
  (c) eviction window — from the entry's write history (the engine's write
      legs, decoded from bronze and census-verified byte-identical to CDP):
      the last write W to the wallet's shared Positions entry on that pool
      strictly before the row's ledger L satisfies
      L - W > minPersistentTTL (2,073,600), with no intervening write in
      (W, L). The first write R at-or-after L is recorded for the audit CSV;
      for 12 of the 33 originally-adjudicated rows the restore lands exactly
      at L (the fold emitted its stale valuation at the restore ledger; the
      engine emitted nothing there), and a minority have no restore inside
      the compared range, so R is reported, not gated on.

A row failing any check is NOT deleted: it is excluded from the SQL and
reported in the transcript for its own adjudication. The run itself continues.

Inputs (read-only; runs on the box that holds the artifact):
  --records   classifier per-row records JSON (all 100 divergences with keys,
              gold values, and engine floor/exact)
  --parts     the engine audit artifact's per-wallet parts directory
Outputs:
  --out-sql   single-transaction DELETE script with a row-count guard
  --out-csv   per-row audit CSV (the retraction record attached to the PR)

The emitted SQL is operator-executed exactly once against mainnet gold_v2.
It is deliberately placed in migrations/data-fixes/, which the relay's glob
migration runner (migrations/*.sql) never picks up.
"""

import argparse
import csv
import json
import os
import sys

MIN_PERSISTENT_TTL = 2_073_600


def class_a_rows(records):
    """Class A = fold values TTL-evicted entries: non-zero gold row whose share
    equals the engine's as-of share. Class B (phantom-zero: share=0, asset=0)
    is explicitly out of scope and needs its own adjudication."""
    out = []
    for r in records:
        share, asset_amount = r["gold"]
        if share == "0" and asset_amount == "0":
            continue  # class B
        out.append(r)
    return out


def verify_row(row, part):
    """Recompute preconditions (a)-(c) for one fold row against the wallet's
    engine part. Returns (ok, detail) where detail carries the audit fields."""
    contract, asset, ptype, ledger = row["contract"], row["asset"], row["type"], row["ledger"]
    gold_share = row["gold"][0]

    key_rows = [
        x for x in part["rows"]
        if x["contract"] == contract and x["asset_id"] == asset and x["position_type"] == ptype
    ]

    # (a) fold-only: the engine emitted no row at this key/ledger.
    if any(x["ledger"] == ledger for x in key_rows):
        return False, {"fail": "engine-row-exists-at-ledger"}

    # (b) exact share vs the engine's as-of (floor) row.
    floor_rows = [x for x in key_rows if x["ledger"] <= ledger]
    if not floor_rows:
        return False, {"fail": "no-engine-floor-row"}
    floor = max(floor_rows, key=lambda x: x["ledger"])
    if floor["share_amount"] != gold_share:
        return False, {"fail": "share-mismatch",
                       "engine_floor_share": floor["share_amount"]}

    # (c) eviction window from the shared Positions entry's write history:
    # any write leg on the pool bumps the entry's TTL anchor.
    entry_writes = sorted({x["ledger"] for x in part["legs"] if x["contract"] == contract})
    before = [x for x in entry_writes if x < ledger]
    if not before:
        return False, {"fail": "no-write-before-row"}
    w = max(before)
    after = [x for x in entry_writes if x >= ledger]
    r = min(after) if after else None
    if ledger - w <= MIN_PERSISTENT_TTL:
        return False, {"fail": "window-shorter-than-min-persistent-ttl",
                       "W": w, "L_minus_W": ledger - w}

    return True, {
        "engine_floor_ledger": floor["ledger"],
        "engine_floor_share": floor["share_amount"],
        "engine_floor_asset_amount": floor["asset_amount"],
        "W": w,
        "R": r if r is not None else "",
        "L_minus_W": ledger - w,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--records", required=True)
    ap.add_argument("--parts", required=True)
    ap.add_argument("--out-sql", required=True)
    ap.add_argument("--out-csv", required=True)
    args = ap.parse_args()

    with open(args.records) as f:
        payload = json.load(f)
    records = payload["divergences"] if isinstance(payload, dict) else payload
    rows = class_a_rows(records)
    print(f"classifier records: {len(records)} divergences, "
          f"{len(rows)} class-A candidates, "
          f"{len(records) - len(rows)} class-B (out of scope)")

    verified, rejected = [], []
    parts_cache = {}
    for row in sorted(rows, key=lambda r: (r["wallet"], r["contract"], r["asset"], r["type"], r["ledger"])):
        wallet = row["wallet"]
        if wallet not in parts_cache:
            with open(os.path.join(args.parts, wallet + ".json")) as f:
                parts_cache[wallet] = json.load(f)
        ok, detail = verify_row(row, parts_cache[wallet])
        if ok:
            verified.append((row, detail))
            print(f"PASS {wallet} {row['contract'][:8]} {row['asset'][:8]} "
                  f"{row['type']} L={row['ledger']} W={detail['W']} R={detail['R']} "
                  f"L-W={detail['L_minus_W']}")
        else:
            rejected.append((row, detail))
            print(f"REJECT {wallet} {row['contract'][:8]} {row['asset'][:8]} "
                  f"{row['type']} L={row['ledger']} reason={detail['fail']} "
                  f"— NOT deleted; needs its own adjudication")

    print(f"verified {len(verified)} / {len(rows)}; rejected {len(rejected)}")

    with open(args.out_csv, "w", newline="") as f:
        wcsv = csv.writer(f)
        wcsv.writerow(["address", "protocol", "contract", "asset_id", "position_type",
                       "ledger", "share_amount", "asset_amount",
                       "engine_floor_ledger", "engine_floor_share",
                       "engine_floor_asset_amount", "last_write_W", "restore_R",
                       "ledger_minus_W"])
        for row, d in verified:
            wcsv.writerow([row["wallet"], "blend", row["contract"], row["asset"],
                           row["type"], row["ledger"], row["gold"][0], row["gold"][1],
                           d["engine_floor_ledger"], d["engine_floor_share"],
                           d["engine_floor_asset_amount"], d["W"], d["R"],
                           d["L_minus_W"]])

    with open(args.out_sql, "w") as f:
        f.write(
            "-- Retract the eviction-window valuation rows from served gold "
            "(relay.lightgate.xyz#77).\n"
            "-- Generated by generate-evicted-window-retraction.py; every row "
            "passed the per-row\n"
            "-- preconditions (fold-only, exact share, eviction window) against "
            "the engine audit\n"
            "-- artifact. See retract-evicted-window-rows.csv for the per-row "
            "record.\n"
            "-- Operator-executed ONCE against mainnet gold_v2. Never run by "
            "the migration runner.\n\n"
            "BEGIN;\n\n"
            "DO $body$\n"
            "DECLARE\n"
            "  deleted integer := 0;\n"
            "  total integer := 0;\n"
            "BEGIN\n"
        )
        for row, _ in verified:
            f.write(
                "  DELETE FROM blend_position_snapshots\n"
                f"    WHERE address = '{row['wallet']}' AND protocol = 'blend'\n"
                f"      AND contract = '{row['contract']}'\n"
                f"      AND asset_id = '{row['asset']}'\n"
                f"      AND position_type = '{row['type']}'\n"
                f"      AND ledger = {row['ledger']};\n"
                "  GET DIAGNOSTICS deleted = ROW_COUNT;\n"
                "  total := total + deleted;\n"
            )
        f.write(
            f"\n  IF total <> {len(verified)} THEN\n"
            f"    RAISE EXCEPTION 'expected exactly {len(verified)} rows deleted, got %', total;\n"
            "  END IF;\n"
            "END\n"
            "$body$;\n\n"
            "COMMIT;\n"
        )

    if rejected:
        print("WARNING: rejected rows remain in gold and need adjudication:",
              file=sys.stderr)
        for row, d in rejected:
            print(f"  {row['wallet']} {row['contract']} {row['asset']} "
                  f"{row['type']} L={row['ledger']}: {d['fail']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

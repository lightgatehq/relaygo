#!/usr/bin/env python3
"""Build the V1-01 close-meta evidence manifest (input to
adjudicate-evicted-window-v2.py) from fetched CDP ledger evidence.

This script is deterministic over its inputs: it performs NO network access.
Ledger evidence is produced by the cdp-proof scratch bin (ledger-json /
scan-json subcommands; see README.md) into per-ledger JSON files, fetched
twice from the public AWS Open Data Stellar pubnet CDP; this builder merges
the two runs, requires byte identity of every ledger digest, and emits the
evidence manifest consumed by the strict classifier.

Per identity (one old-CSV row = address, protocol, contract, asset_id,
position_type, ledger L) it records:
  - events_at_L: every Positions change for the wallet's entry at L, in
    transaction/change order, exact XDR variants, value digests, and the
    candidate bucket share (reserve_index x position_type map);
  - w_event: the final same-ledger post-image at the old CSV's last_write_W
    (verifying W names a real write to the entry);
  - s_event: for rows silent at L, the first live post-image after L found
    in the fetched evidence set (LedgerEntryRestored image digest enables
    the no-intervening-value-write bound of A-01 leg 1+2);
  - corroboration: non-authoritative hints (e.g. RPC point checks) recorded
    for D-12 review — never used by the classifier;
  - hot_archive (A-01 leg 4, optional): for identities with no post-L live
    post-image, the history-archive hot-archive fingerprint — per checkpoint,
    the wallet's Positions disposition (ARCHIVED/LIVE/ABSENT) read from raw
    `HotArchiveBucketEntry` XDR (relay.rs chain::bucket::push_archived drops
    lastModified/value, so this is read directly), with every fetched
    artifact (HAS + each hot-archive bucket) URL- and SHA-256-pinned. NOTE:
    the hot archive carries NO TTL entries (verified empirically: zero
    LedgerEntryData::Ttl across all hot buckets), so liveUntil is not
    recoverable there; the proof uses archive membership at a checkpoint
    strictly before L plus archived-at the checkpoint covering L instead
    (see the classifier docstring, leg 4).

The reserve map (asset_id -> reserve index per pool) is anchored by the
chain-pinned ResList CREATED events (index 0 = XLM on both pools, identical
initial lists, append-only per pool/src/pool/config.rs initialize_reserve)
and derived for indices >= 1 by share-consistency across all rows live at L
(54 independent wallet-specific share matches, zero conflicts, matching the
three proven rows). A full scan of the ResList append history was not run
(cost); the derivation is recorded here for D-12 review.

Hot-archive inputs are produced by `cdp-proof hot-archive` (two independent
fresh fetch runs per checkpoint; the builder requires identical artifact
digests and findings across runs, same discipline as the CDP ledger runs).

Usage:
  build-evidence-manifest-v2.py --rows retract-evicted-window-rows.csv \
      --run1 DIR [--run1 DIR ...] --run2 DIR [--run2 DIR ...] \
      --reslist JSON [--reslist JSON ...] \
      --corroboration rpc-corroboration.json \
      [--hot-archive-run1 JSON ...] [--hot-archive-run2 JSON ...] \
      --expect-count 58 --out evidence.json
"""
import argparse
import csv
import glob
import importlib.util
import json
import os
import sys

_spec = importlib.util.spec_from_file_location(
    "adjudicate_v2",
    os.path.join(os.path.dirname(os.path.abspath(__file__)),
                 "adjudicate-evicted-window-v2.py"))
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
evidence_integrity = _mod.evidence_integrity
_atomic_write = _mod._atomic_write

POOLS = (
    "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD",
    "CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS",
)
PTYPE_MAP = {"collateral": "collateral", "liability": "liabilities",
             "supply": "supply"}

# Chain-pinned anchor: ResList CREATED events at 56615477 (Fixed) and
# 56658898 (YBX) both hold [XLM] — index 0 is CAS3J7GY (XLM) on both pools.
# Indices >= 1 derived by share-consistency (see module docstring); every
# row live at L matched its old-CSV share at exactly one index.
RESERVE_MAP = {
    "CAJJZSGMMM3PD7N33TAPHGBUGTB43OC73HVIK2L2G6BNGGGYOSSYBXBD": {
        "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA": 0,
        "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75": 1,
        "CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV": 2,
    },
    "CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS": {
        "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA": 0,
        "CCW67TSZV3SSS2HXMBQ5JFGCKJNXKZM7UQUWUZPUTHXSTZLEO7SJMI75": 1,
        "CDTKPWPLOURQA2SGTKTUQOWRCBZEORB4BWBOMJ3D3ZTQQSGE5F6JBQLV": 2,
        "CAUIKL3IYGMERDRUN6YSCLWVAKIFG5Q4YJHUKM4S4NJZQIA3BAS6OJPK": 3,
        "CB226ZOEYXTBPD3QEGABTJYSKZVBP2PASEISLG3SBMTN5CE4QZUVZ3CE": 4,
        "CBLV4ATSIWU67CFSQU2NVRKINQIKUZ2ODSZBUJTJ43VJVRSBTZYOPNUR": 5,
    },
}


def load_run(dirs):
    """Merge per-ledger JSON evidence from one fetch run; digest conflicts
    between directories of the same run are fatal."""
    ledgers = {}
    for d in dirs:
        for path in sorted(glob.glob(os.path.join(d, "*.json"))):
            with open(path) as f:
                doc = json.load(f)
            seq = doc["ledger"]
            if seq in ledgers:
                if ledgers[seq]["lcm_xdr_sha256"] != doc["lcm_xdr_sha256"]:
                    raise SystemExit(
                        f"FATAL: same-run digest conflict at ledger {seq}")
                # Same ledger from another dir (e.g. wider pool filter):
                # keep the copy with more decoded changes.
                if len(doc["changes"]) > len(ledgers[seq]["changes"]):
                    ledgers[seq] = doc
            else:
                ledgers[seq] = doc
    return ledgers


def entry_events(ledger_doc, contract, address):
    evs = [c for c in ledger_doc["changes"]
           if c.get("tag") == "Positions" and c["contract"] == contract
           and address in c["addrs"]]
    evs.sort(key=lambda c: c["order"])
    return evs


def with_bucket_share(ev, ptype, rindex):
    m = ev.get(PTYPE_MAP[ptype], {})
    out = {
        "order": ev["order"], "site": ev["site"], "variant": ev["variant"],
        "key_sha256": ev["key_sha256"], "value_sha256": ev["value_sha256"],
        "bucket_share": m.get(str(rindex)),
    }
    return out


def load_hot_archive(paths):
    """Load cdp-proof hot-archive outputs keyed by checkpoint. Several
    findings files may cover the same checkpoint (disjoint wallet sets);
    they must agree on the HAS/bucket artifacts and are merged."""
    out = {}
    for p in paths:
        with open(p) as f:
            doc = json.load(f)
        cp = doc["checkpoint"]
        if cp in out:
            prev = out[cp]
            if prev["has_sha256"] != doc["has_sha256"]:
                raise SystemExit(f"FATAL: same-run HAS digest conflict at "
                                 f"checkpoint {cp}")
            if [x["raw_gz_sha256"] for x in prev["hot_buckets"]] != \
                    [x["raw_gz_sha256"] for x in doc["hot_buckets"]]:
                raise SystemExit(f"FATAL: same-run bucket digest conflict "
                                 f"at checkpoint {cp}")
            seen = {f["wallet"] for f in prev["findings"]}
            for f in doc["findings"]:
                if f["wallet"] in seen:
                    raise SystemExit(f"FATAL: duplicate hot-archive findings "
                                     f"for {f['wallet'][:8]} at checkpoint "
                                     f"{cp}")
            prev["findings"].extend(doc["findings"])
        else:
            out[cp] = doc
    return out


FINDING_FIELDS = ("disposition", "last_modified", "live_until",
                  "value_sha256", "key_sha256", "ttl_key_hash")


def check_hot_archive_runs(run1, run2):
    """Byte-identity across the two independent hot-archive fetch runs."""
    if set(run1) != set(run2):
        raise SystemExit(f"FATAL: hot-archive checkpoint set mismatch "
                         f"run1={sorted(run1)} run2={sorted(run2)}")
    for cp in run1:
        a, b = run1[cp], run2[cp]
        if a["has_sha256"] != b["has_sha256"]:
            raise SystemExit(f"FATAL: hot-archive HAS digest mismatch at "
                             f"checkpoint {cp}")
        da = [x["raw_gz_sha256"] for x in a["hot_buckets"]]
        db = [x["raw_gz_sha256"] for x in b["hot_buckets"]]
        if da != db:
            raise SystemExit(f"FATAL: hot-archive bucket digests mismatch "
                             f"at checkpoint {cp}")
        fa = {f["wallet"]: f for f in a["findings"]}
        fb = {f["wallet"]: f for f in b["findings"]}
        if set(fa) != set(fb):
            raise SystemExit(f"FATAL: hot-archive wallet set mismatch at "
                             f"checkpoint {cp}")
        for w in fa:
            for field in FINDING_FIELDS:
                if fa[w].get(field) != fb[w].get(field):
                    raise SystemExit(
                        f"FATAL: hot-archive finding mismatch for {w[:8]} "
                        f"field {field} at checkpoint {cp}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", required=True)
    ap.add_argument("--run1", action="append", required=True)
    ap.add_argument("--run2", action="append", required=True)
    ap.add_argument("--reslist", action="append", default=[])
    ap.add_argument("--corroboration", default=None)
    ap.add_argument("--hot-archive-run1", action="append", default=[])
    ap.add_argument("--hot-archive-run2", action="append", default=[])
    ap.add_argument("--out", required=True)
    ap.add_argument("--expect-count", type=int, required=True,
                    help="mandatory exact input row count (58 for the #101 "
                         "row set); a truncated --rows CSV fails loudly")
    args = ap.parse_args()

    run1 = load_run(args.run1)
    run2 = load_run(args.run2)
    # Byte identity across the two independent network fetch runs.
    only1 = sorted(set(run1) - set(run2))
    only2 = sorted(set(run2) - set(run1))
    if only1 or only2:
        raise SystemExit(f"FATAL: ledger set mismatch run1-only={only1} "
                         f"run2-only={only2}")
    mism = [s for s in run1
            if run1[s]["lcm_xdr_sha256"] != run2[s]["lcm_xdr_sha256"]
            or run1[s]["raw_zst_sha256"] != run2[s]["raw_zst_sha256"]]
    if mism:
        raise SystemExit(f"FATAL: byte-identity mismatch at ledgers {mism}")

    with open(args.rows) as f:
        rows = list(csv.DictReader(f))
    if len(rows) != args.expect_count:
        raise SystemExit(f"FATAL: expected {args.expect_count} input rows, "
                         f"got {len(rows)} (truncated or wrong --rows file)")

    ledger_table = {}
    for seq, doc in sorted(run1.items()):
        ledger_table[str(seq)] = {
            "object_key": doc["object_key"],
            "raw_zst_sha256": doc["raw_zst_sha256"],
            "batch_xdr_sha256": doc["batch_xdr_sha256"],
            "lcm_xdr_sha256": doc["lcm_xdr_sha256"],
            "header_hash": doc["header_hash"],
            "previous_hash": doc["previous_hash"],
            "close_time": doc["close_time"],
        }

    reslist_evidence = []
    for path in args.reslist:
        with open(path) as f:
            doc = json.load(f)
        for c in doc["changes"]:
            if c.get("tag") == "ResList" and "reslist" in c:
                reslist_evidence.append({
                    "ledger": doc["ledger"],
                    "lcm_xdr_sha256": doc["lcm_xdr_sha256"],
                    "contract": c["contract"], "variant": c["variant"],
                    "reslist": c["reslist"],
                })

    corroboration = None
    if args.corroboration:
        with open(args.corroboration) as f:
            corroboration = json.load(f)

    hot_archive = None
    if args.hot_archive_run1 or args.hot_archive_run2:
        ha_run1 = load_hot_archive(args.hot_archive_run1)
        ha_run2 = load_hot_archive(args.hot_archive_run2)
        check_hot_archive_runs(ha_run1, ha_run2)
        hot_archive = ha_run1

    identities = []
    for r in rows:
        L = int(r["ledger"])
        W = int(r["last_write_W"])
        contract, address = r["contract"], r["address"]
        rindex = RESERVE_MAP[contract][r["asset_id"]]
        ptype = r["position_type"]

        evs_L = [with_bucket_share(c, ptype, rindex)
                 for c in entry_events(run1[L], contract, address)]
        key_sha = evs_L[0]["key_sha256"] if evs_L else None

        w_event = None
        if W in run1:
            evs_W = entry_events(run1[W], contract, address)
            if evs_W:
                if key_sha is None:
                    key_sha = evs_W[0]["key_sha256"]
                if evs_W[-1]["variant"] in ("CREATED", "UPDATED", "RESTORED"):
                    w_event = {"ledger": W, "variant": evs_W[-1]["variant"],
                               "value_sha256": evs_W[-1]["value_sha256"]}

        s_event = None
        if not evs_L:
            # First live post-image after L anywhere in the fetched set.
            for seq in sorted(run1):
                if seq <= L:
                    continue
                evs_S = entry_events(run1[seq], contract, address)
                if evs_S:
                    first = evs_S[0]
                    s_event = {"ledger": seq, "variant": first["variant"],
                               "value_sha256": first["value_sha256"]}
                    break

        entry = {
            "identity": {
                "address": address, "protocol": r["protocol"],
                "contract": contract, "asset_id": r["asset_id"],
                "position_type": ptype, "ledger": L,
            },
            "reserve_index": rindex,
            "entry_key_sha256": key_sha,
            "old_row": {
                "share_amount": r["share_amount"],
                "asset_amount": r["asset_amount"],
                "last_write_W": W,
                "restore_R": int(r["restore_R"]) if r["restore_R"] else None,
            },
            "events_at_L": evs_L,
            "w_event": w_event,
            "s_event": s_event,
        }
        if key_sha is None:
            raise SystemExit(f"FATAL: no entry evidence at all for "
                             f"{address[:8]} L={L}")
        if corroboration:
            for chk in corroboration.get("checks", []):
                if chk.get("address") == address and chk.get("contract") == contract:
                    entry["corroboration"] = chk
        if hot_archive:
            observations = []
            for cp in sorted(hot_archive):
                doc = hot_archive[cp]
                if doc["pool"] != contract:
                    continue
                hit = next((f for f in doc["findings"]
                            if f["wallet"] == address), None)
                if hit is None:
                    continue
                observations.append({
                    "checkpoint": cp,
                    "has_url": doc["has_url"],
                    "has_sha256": doc["has_sha256"],
                    "has_current_ledger": doc["has_current_ledger"],
                    "buckets": [{
                        "hash": b["hash"], "url": b["url"],
                        "raw_gz_bytes": b["raw_gz_bytes"],
                        "raw_gz_sha256": b["raw_gz_sha256"],
                        "xdr_sha256": b["xdr_sha256"],
                        "content_hash_verified": b["content_hash_verified"],
                    } for b in doc["hot_buckets"]],
                    "disposition": hit["disposition"],
                    "last_modified": hit["last_modified"],
                    "live_until": hit["live_until"],
                    "value_sha256": hit["value_sha256"],
                    "key_sha256": hit["key_sha256"],
                    "bucket_share": hit.get(PTYPE_MAP[ptype], {}).get(
                        str(rindex)),
                })
            if observations:
                entry["hot_archive"] = {
                    "archive_base_url": hot_archive[observations[0]
                                                  ["checkpoint"]]
                    ["archive_base_url"],
                    "observations": observations,
                }
        identities.append(entry)

    manifest = {
        "schema": "v1-01-evidence/1",
        "constants": {"maxEntryTTL": 3110400, "minPersistentTTL": 2073600},
        "source": {
            "base_url": "https://aws-public-blockchain.s3.amazonaws.com/"
                        "v1.1/stellar/ledgers/pubnet",
            "config_sha256": "9d702724e906490cf21369eef44f821e675a4ee04855dc53b331a6ad969040df",
            "decoder": "cdp-proof ledger-json (scratchpad/v1-01-cdp-proof), "
                       "relay.rs chain 0431147d2ec3b27dc1e73567ec9e88cd913aa"
                       "276 + stellar-xdr 27 raw variants",
        },
        "byte_identity": {"runs": 2, "identical": True,
                          "ledger_count": len(run1)},
        "reserve_map": {
            "map": RESERVE_MAP,
            "anchor": reslist_evidence,
            "provenance": "index 0 chain-pinned by ResList CREATED events "
                          "(identical initial lists, append-only); indices "
                          ">= 1 derived by share-consistency across all rows "
                          "live at L (zero conflicts; matches the three "
                          "proven rows); full ResList append history not "
                          "scanned (cost) — flagged for D-12 review",
        },
        "corroboration": corroboration,
        "ledgers": ledger_table,
        "identities": identities,
    }
    manifest["integrity_sha256"] = evidence_integrity(manifest)
    _atomic_write(args.out,
                  lambda f: (json.dump(manifest, f, indent=2),
                             f.write("\n")))
    silent = sum(1 for e in identities if not e["events_at_L"])
    print(f"evidence: {len(identities)} identities, {len(run1)} ledgers, "
          f"{silent} silent at L, byte-identical across 2 runs")


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""V1-01 strict eviction-window adjudication classifier (issue #101, supersedes
generate-evicted-window-retraction.py — see README.md).

Consumes an explicit close-meta evidence manifest (schema v1-01-evidence/1)
keyed by full ledger-entry identity — ordered events with exact XDR variants
(LedgerEntryRestored never collapsed to Updated), final values, source
coordinates, and SHA-256 digests — and emits only four classes per D-02/A-01:

  VALID_RESTORE  close-meta at L carries a live post-image of the wallet's
                 Positions entry via LedgerEntryRestored, and the final
                 same-ledger post-image (restore + later updates folded in
                 transaction/change order) contains the candidate bucket.
  VALID_LIVE     close-meta at L carries an ordinary (non-restore) live
                 post-image containing the bucket; no proven eviction
                 interval contains L.
  GHOST          no live post-image at L, AND E < L proven by A-01 legs,
                 AND a proven restore/live post-image at S > L (or bounded
                 no-restore evidence reaching past L).
  UNRESOLVED     any endpoint, key mapping, ledger bytes, or final
                 same-ledger value unavailable or contradictory.

E is an INFERRED bound (A-01): the CDP dataset does not populate
EvictedLedgerKeys. Legs, in precedence order:
  (1) protocol-forced: verified last write W with L - W > maxEntryTTL
      (3,110,400). W is verified by decoding ledger W and confirming a write
      to the entry; "no intervening value write in (W, L)" is bounded by the
      first live post-image after W being a LedgerEntryRestored at S whose
      restored image is byte-identical (SHA-256 of the value XDR) to the
      final post-image at W. Rows where this bound cannot be established do
      not use this leg.
  (2) restore-implied window combined with (1): the LedgerEntryRestored at
      S > L proves the entry was archived on (E, S); with (1) this yields the
      strict open interval E < L < S.
  (3) bucket-list snapshot absence: DROPPED. relay.rs ArchiveSource can read
      a checkpoint's full bucket list, but proving absence requires the
      entire live+hot-archive bucket set per checkpoint (~40 distinct
      checkpoints for this row set) — not practically available.
  (4) history-archive hot-archive fingerprint (Route B of sprint
      D12-OPTIONS.md): for any row silent at L with verified W that carries
      hot-archive evidence. When present, this leg is evaluated BEFORE legs
      (1)+(2): it is chain-pinned and free of the TTL-extension assumption,
      and its refusals are binding (a row whose leg-4 evidence is
      non-decisive is UNRESOLVED, never silently demoted to the
      assumption-dependent legs). The Stellar history archive's hot-archive
      section is read at two checkpoints from raw HotArchiveBucketEntry
      XDR: C_early, the last checkpoint strictly before L, and C_late, the
      checkpoint containing L. GHOST requires, at BOTH checkpoints: the
      Positions entry present as an ARCHIVED entry with
      lastModifiedLedgerSeq == W (a write or restore after W would reset
      it — restore semantics chain-verified) and the archived value
      byte-identical (SHA-256) to the final post-image at W. Archive
      membership at C_early < L proves eviction E <= C_early < L directly;
      archived-at-C_late with lastModified == W is bounded no-restore
      evidence reaching past L (through C_late). Because eviction is proven
      by membership, a pure TTL extension in (W, L) is MOOT — it could only
      have delayed eviction, and eviction before L is proven directly. Any
      other shape (LIVE key, entry ABSENT from the hot archive at a
      required checkpoint, lastModified != W, value mismatch) is a refusal:
      UNRESOLVED, never forced.
      Implementation note: the hot archive carries no TTL entries (zero
      LedgerEntryData::Ttl across all hot buckets at both checkpoints —
      empirically verified), so liveUntil is not recoverable from the
      archive; the two-checkpoint membership proof replaces the
      liveUntil-fingerprint design sketched in D12-OPTIONS.md.

Blend TTL note (recorded for D-12 review): the pool extends a Positions
entry's TTL on reads as well as writes (pool/src/storage.rs
get_persistent_default). A pure TTL extension in (W, L) that never touches
the entry's value is not visible in ContractData close-meta; leg (1) assumes
none occurred. Misclassification risk is asymmetric-safe: a wrongly-ghosted
row stays absent (status quo), a valid class never rests on inferred E.
Leg (4) rows need no such assumption: eviction before L is proven by
hot-archive membership, not by TTL arithmetic.

Fail-closed (D-03): duplicate identities, missing endpoints, malformed or
contradictory digests, contradictory post-images, or any UNRESOLVED row are
fatal — no CSV is emitted unless every input row resolves. The expected
input identity count is MANDATORY (`--expect-count`, 58 for the #101 row
set): a truncated input fails loudly. Outputs are written to temp files and
atomically renamed on success; a failed rerun (validation failure, count
mismatch, unresolved rows) removes any prior run's CSV (and, for
pre-manifest failures, the manifest too) so a stale green adjudication is
never presented as current.

Usage:
  adjudicate-evicted-window-v2.py --evidence E.json --out-csv C.csv \
      --out-manifest M.json --expect-count 58
Exit: 0 all resolved; 2 validation failure; 3 unresolved rows (manifest only).
"""

import argparse
import csv
import hashlib
import json
import os
import sys

SCHEMA = "v1-01-evidence/1"
MAX_ENTRY_TTL = 3_110_400
MIN_PERSISTENT_TTL = 2_073_600


def evidence_integrity(evidence):
    """SHA-256 over the canonical serialization of the evidence payload
    (ledgers table + identities). The builder records it as
    integrity_sha256; any hand-edit of a digest, event, or value without
    recomputing the root is fatal (D-03 fail-closed)."""
    payload = json.dumps({"ledgers": evidence["ledgers"],
                          "identities": evidence["identities"]},
                         sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()

LIVE_VARIANTS = ("CREATED", "UPDATED", "RESTORED")

CSV_COLUMNS = [
    "address", "protocol", "contract", "asset_id", "position_type", "ledger",
    "class", "proof_leg", "event_variants_at_L", "E_bound", "E_how",
    "S_ledger", "S_variant", "final_bucket_share", "old_share_amount",
    "share_matches_old", "W_ledger", "W_verified", "reason",
]


class Fatal(Exception):
    pass


def is_hex64(s):
    return isinstance(s, str) and len(s) == 64 and all(
        c in "0123456789abcdef" for c in s)


def identity_key(ident):
    return (ident["address"], ident["protocol"], ident["contract"],
            ident["asset_id"], ident["position_type"], int(ident["ledger"]))


def validate_manifest(m):
    if m.get("schema") != SCHEMA:
        raise Fatal(f"schema must be {SCHEMA!r}, got {m.get('schema')!r}")
    consts = m.get("constants", {})
    if consts.get("maxEntryTTL") != MAX_ENTRY_TTL:
        raise Fatal("constants.maxEntryTTL mismatch")
    if consts.get("minPersistentTTL") != MIN_PERSISTENT_TTL:
        raise Fatal("constants.minPersistentTTL mismatch")
    bi = m.get("byte_identity", {})
    if not (bi.get("runs", 0) >= 2 and bi.get("identical") is True):
        raise Fatal("byte_identity: two byte-identical fetch runs required")
    ledgers = m.get("ledgers")
    if not isinstance(ledgers, dict) or not ledgers:
        raise Fatal("ledgers table missing")
    for seq, meta in ledgers.items():
        if not seq.isdigit():
            raise Fatal(f"bad ledger key {seq!r}")
        for field in ("object_key", "raw_zst_sha256", "batch_xdr_sha256",
                      "lcm_xdr_sha256", "header_hash"):
            if field not in meta:
                raise Fatal(f"ledger {seq}: missing {field}")
        for field in ("raw_zst_sha256", "batch_xdr_sha256", "lcm_xdr_sha256",
                      "header_hash"):
            if not is_hex64(meta[field]):
                raise Fatal(f"ledger {seq}: malformed {field}")
    identities = m.get("identities")
    if not isinstance(identities, list) or not identities:
        raise Fatal("identities missing")
    seen = {}
    for row in identities:
        k = identity_key(row["identity"])
        if k in seen:
            raise Fatal(f"duplicate identity {k}")
        seen[k] = True
        for field in ("reserve_index", "events_at_L", "entry_key_sha256",
                      "old_row"):
            if field not in row:
                raise Fatal(f"{k}: missing {field}")
        if not is_hex64(row["entry_key_sha256"]):
            raise Fatal(f"{k}: malformed entry_key_sha256")
        _validate_events(k, row, ledgers)
    if not is_hex64(m.get("integrity_sha256", "")):
        raise Fatal("integrity_sha256 missing or malformed")
    if m["integrity_sha256"] != evidence_integrity(m):
        raise Fatal("integrity_sha256 mismatch: evidence payload was "
                    "modified after the build")
    return seen


def _validate_events(k, row, ledgers):
    """Event integrity: referenced ledgers exist, digests well-formed, no
    contradictory post-images, events_at_L strictly ordered."""
    orders = set()
    prev_order = -1
    for e in row["events_at_L"]:
        if e.get("variant") not in LIVE_VARIANTS + ("REMOVED",):
            raise Fatal(f"{k}: bad variant {e.get('variant')!r}")
        if not is_hex64(e.get("value_sha256", "")):
            raise Fatal(f"{k}: event missing value digest")
        if e.get("key_sha256") != row["entry_key_sha256"]:
            raise Fatal(f"{k}: event key digest mismatch")
        o = int(e.get("order"))
        if o in orders:
            raise Fatal(f"{k}: contradictory post-images (dup order {o})")
        if o <= prev_order:
            raise Fatal(f"{k}: events_at_L out of order")
        orders.add(o)
        prev_order = o
    for role in ("w_event", "s_event"):
        ev = row.get(role)
        if ev is None:
            continue
        if str(ev.get("ledger")) not in ledgers:
            raise Fatal(f"{k}: {role} references unknown ledger")
        if not is_hex64(ev.get("value_sha256", "")):
            raise Fatal(f"{k}: {role} missing value digest")
    ha = row.get("hot_archive")
    if ha is not None:
        _validate_hot_archive(k, ha, row["entry_key_sha256"])


def _validate_hot_archive(k, ha, key_sha256):
    """A-01 leg (4) evidence integrity: well-formed checkpoints, pinned
    digests, content-verified buckets, consistent disposition fields."""
    obs = ha.get("observations")
    if not isinstance(obs, list) or not obs:
        raise Fatal(f"{k}: hot_archive observations missing")
    prev = -1
    for o in obs:
        cp = o.get("checkpoint")
        if not isinstance(cp, int) or cp <= 0 or cp % 64 != 63:
            raise Fatal(f"{k}: bad hot-archive checkpoint {cp!r}")
        if cp <= prev:
            raise Fatal(f"{k}: hot-archive observations out of order")
        prev = cp
        if not is_hex64(o.get("has_sha256", "")):
            raise Fatal(f"{k}: hot-archive checkpoint {cp} missing HAS digest")
        if o.get("has_current_ledger") != cp:
            raise Fatal(f"{k}: hot-archive checkpoint {cp} HAS currentLedger "
                        "mismatch")
        buckets = o.get("buckets")
        if not isinstance(buckets, list) or not buckets:
            raise Fatal(f"{k}: hot-archive checkpoint {cp} has no buckets")
        for b in buckets:
            for field in ("hash", "raw_gz_sha256", "xdr_sha256"):
                if not is_hex64(b.get(field, "")):
                    raise Fatal(f"{k}: hot-archive checkpoint {cp} bucket "
                                f"missing {field}")
            if b.get("content_hash_verified") is not True:
                raise Fatal(f"{k}: hot-archive checkpoint {cp} bucket "
                            f"{b.get('hash', '')[:8]} failed content-hash "
                            "verification")
            if b["hash"] != b["xdr_sha256"]:
                raise Fatal(f"{k}: hot-archive checkpoint {cp} bucket hash "
                            "!= decompressed-content digest")
        if not is_hex64(o.get("key_sha256", "")):
            raise Fatal(f"{k}: hot-archive checkpoint {cp} missing key digest")
        if o.get("key_sha256") != key_sha256:
            raise Fatal(f"{k}: hot-archive checkpoint {cp} key digest "
                        "mismatch")
        disp = o.get("disposition")
        if disp not in ("ARCHIVED", "LIVE", "ABSENT"):
            raise Fatal(f"{k}: hot-archive checkpoint {cp} bad disposition "
                        f"{disp!r}")
        if "bucket_share" not in o:
            raise Fatal(f"{k}: hot-archive checkpoint {cp} missing "
                        "bucket_share")
        if disp == "ARCHIVED":
            if not isinstance(o.get("last_modified"), int):
                raise Fatal(f"{k}: hot-archive checkpoint {cp} ARCHIVED "
                            "without last_modified")
            if not is_hex64(o.get("value_sha256", "")):
                raise Fatal(f"{k}: hot-archive checkpoint {cp} ARCHIVED "
                            "without value digest")


def classify(row):
    """Apply D-02/A-01 to one identity. Returns a decision dict; 'class' is
    one of VALID_RESTORE / VALID_LIVE / GHOST / UNRESOLVED."""
    ident = row["identity"]
    L = int(ident["ledger"])
    old = row["old_row"]
    out = {
        "identity": ident,
        "reserve_index": row["reserve_index"],
        "class": None,
        "proof_leg": "",
        "event_variants_at_L": "",
        "E_bound": "",
        "E_how": "",
        "S_ledger": "",
        "S_variant": "",
        "final_bucket_share": "",
        "old_share_amount": old.get("share_amount", ""),
        "share_matches_old": "",
        "W_ledger": old.get("last_write_W", ""),
        "W_verified": "",
        "reason": "",
    }

    events_L = row["events_at_L"]
    out["event_variants_at_L"] = "|".join(e["variant"] for e in events_L)

    if events_L:
        final = events_L[-1]
        if final["variant"] == "REMOVED":
            out["class"] = "UNRESOLVED"
            out["reason"] = "entry removed at L; cannot adjudicate"
            return out
        share = final.get("bucket_share")
        if share is None:
            out["class"] = "UNRESOLVED"
            out["reason"] = ("live post-image at L but candidate bucket "
                             "absent from final same-ledger image")
            return out
        out["final_bucket_share"] = str(share)
        out["share_matches_old"] = str(
            str(share) == str(old.get("share_amount", ""))).lower()
        out["S_ledger"] = L
        if any(e["variant"] == "RESTORED" for e in events_L):
            out["class"] = "VALID_RESTORE"
            out["proof_leg"] = "restore-at-L"
            out["S_variant"] = "RESTORED"
            out["reason"] = (
                "LedgerEntryRestored post-image of the entry at L; final "
                "same-ledger image contains the bucket with the "
                "adjudicated share")
        else:
            out["class"] = "VALID_LIVE"
            out["proof_leg"] = "live-at-L"
            out["S_variant"] = final["variant"]
            out["reason"] = (
                "ordinary live post-image containing the bucket at L; an "
                "ordinary write proves the entry live at L, so no eviction "
                "interval can contain L")
        if out["share_matches_old"] == "false":
            out["reason"] += ("; NOTE: adjudicated share differs from the "
                              "old CSV (old CSV is evidence, not authority)")
        return out

    # --- silent at L: GHOST requires proven E < L (A-01 legs) -------------
    w = row.get("w_event")
    if w is None:
        out["class"] = "UNRESOLVED"
        out["reason"] = ("no live post-image at L and the old CSV's "
                         "last_write_W could not be verified as a write to "
                         "the entry")
        return out
    W = int(w["ledger"])
    out["W_ledger"] = W
    out["W_verified"] = "true"
    ha = row.get("hot_archive")
    if ha is not None:
        # Leg (4) is chain-pinned and assumption-free: when hot-archive
        # evidence is attached it outranks the TTL-assumption-dependent
        # legs (1)+(2), and its refusals are binding.
        return _classify_leg4(row, out, w, W, L, old, ha)
    if L - W <= MAX_ENTRY_TTL:
        out["class"] = "UNRESOLVED"
        out["E_bound"] = W + MAX_ENTRY_TTL
        out["E_how"] = "not-established"
        out["reason"] = (
            f"protocol-forced arithmetic fails: L-W={L - W} not greater "
            f"than maxEntryTTL={MAX_ENTRY_TTL}; leg (3) bucket snapshots "
            "dropped (not practically available)")
        return out

    s = row.get("s_event")
    if s is None:
        scan = row.get("scan") or {}
        out["class"] = "UNRESOLVED"
        reason = (
            "no live post-image at L and no restore/live post-image found "
            f"within the documented scan bound (start={scan.get('start')}, "
            f"cap={scan.get('cap')}); cannot bound intervening writes in "
            "(W, L), so leg (1) is unusable for this row")
        corr = row.get("corroboration")
        if corr:
            reason += (
                ". Non-authoritative corroboration recorded for D-12 "
                f"review: {corr.get('result')}; {corr.get('reading')}")
        out["reason"] = reason
        return out
    S = int(s["ledger"])
    out["S_ledger"] = S
    out["S_variant"] = s["variant"]
    if S <= L:
        out["class"] = "UNRESOLVED"
        out["reason"] = f"s_event at {S} not strictly after L={L}"
        return out
    if s["variant"] != "RESTORED":
        out["class"] = "UNRESOLVED"
        out["reason"] = (
            f"first live post-image after L is an ordinary {s['variant']} "
            f"at {S}: proves the entry live at L (no restore in (W, S]) "
            "yet no post-image exists at L; outside the strict class "
            "definitions")
        return out
    if s["value_sha256"] != w["value_sha256"]:
        out["class"] = "UNRESOLVED"
        out["reason"] = (
            "restored image at S differs from the final post-image at W: "
            "an intervening value write in (W, S) is unaccounted for; "
            "cannot bound the last write before eviction")
        return out

    out["class"] = "GHOST"
    out["proof_leg"] = "A01-leg1+2:protocol-forced+restore-implied"
    out["E_bound"] = W + MAX_ENTRY_TTL
    out["E_how"] = (
        f"verified write at W={W}; L-W={L - W} > maxEntryTTL; first live "
        f"post-image after W is LedgerEntryRestored at S={S} with restored "
        "image byte-identical to the final post-image at W (no intervening "
        "value write); entry archived on (E, S) with E <= W+maxEntryTTL < L")
    out["reason"] = (
        "no live post-image at L; strict open interval E < L < S proven by "
        "A-01 legs (1)+(2). Blend extends Positions TTL on reads "
        "(storage.rs get_persistent_default): a pure TTL extension in (W, "
        "L) invisible to ContractData meta is assumed absent; risk is "
        "asymmetric-safe (a wrongly-ghosted row stays absent)")
    return out


def _classify_leg4(row, out, w, W, L, old, ha):
    """A-01 leg (4): history-archive hot-archive fingerprint (Route B).

    Decisive shape: ARCHIVED at C_early (last checkpoint < L, > W) and at
    C_late (checkpoint containing L), both with lastModified == W and value
    byte-identical to the final post-image at W. Anything else refuses."""
    obs = ha["observations"]
    early = [o for o in obs if W < o["checkpoint"] < L]
    late = [o for o in obs
            if o["checkpoint"] >= L and o["checkpoint"] - 63 <= L]

    def refuse(reason):
        out["class"] = "UNRESOLVED"
        out["reason"] = reason
        return out

    if not early:
        return refuse(
            "hot-archive evidence has no checkpoint strictly between W and "
            "L; cannot bound E < L")
    if not late:
        return refuse(
            "hot-archive evidence has no checkpoint containing L; cannot "
            "bound restore/write state through L")
    c_early = early[-1]
    c_late = late[0]
    for o in (c_early, c_late):
        cp = o["checkpoint"]
        disp = o["disposition"]
        if disp == "LIVE":
            return refuse(
                f"hot-archive LIVE key at checkpoint {cp}: the entry left "
                "the hot archive (restored to live state); outside the "
                "strict classes, refusing to classify")
        if disp == "ABSENT":
            return refuse(
                f"entry not in the hot archive at checkpoint {cp}: either "
                "still live there or purged; eviction before L cannot be "
                "bounded from this evidence, refusing to classify")
        if o["last_modified"] != W:
            return refuse(
                f"archived entry at checkpoint {cp} has "
                f"lastModifiedLedgerSeq={o['last_modified']} != W={W}: an "
                "unaccounted write/restore in (W, C]; refusing to classify")
        if o["value_sha256"] != w["value_sha256"]:
            return refuse(
                f"archived value at checkpoint {cp} differs (SHA-256) from "
                "the final post-image at W: unaccounted intervening value "
                "write; refusing to classify")

    ce, cl = c_early["checkpoint"], c_late["checkpoint"]
    out["class"] = "GHOST"
    out["proof_leg"] = "A01-leg4:hot-archive-fingerprint"
    out["E_bound"] = ce
    out["E_how"] = (
        f"ARCHIVED in the history-archive hot archive at checkpoint {ce} "
        f"(< L={L}) and at checkpoint {cl} (contains L), both with "
        f"lastModifiedLedgerSeq == W == {W} and value byte-identical "
        "(SHA-256) to the final post-image at W: no write or restore in "
        f"(W, {cl}] ⊇ (W, L]; eviction E <= {ce} < L proven by archive "
        "membership, so any pure TTL extension in (W, L) is moot")
    out["S_ledger"] = cl
    out["S_variant"] = "HOT_ARCHIVE_ARCHIVED"
    share = c_late.get("bucket_share")
    if share is not None:
        out["final_bucket_share"] = str(share)
        out["share_matches_old"] = str(
            str(share) == str(old.get("share_amount", ""))).lower()
    out["reason"] = (
        "no live post-image at L; strict E < L proven by A-01 leg (4): "
        "history-archive hot-archive membership at a checkpoint before L "
        "and archived state (lastModified == W, W-image value) at the "
        "checkpoint containing L. Chain-pinned: HAS + hot-archive buckets "
        "SHA-256-pinned in the evidence manifest, two byte-identical fetch "
        "runs, bucket content hashes verified against their names")
    return out


def _atomic_write(path, write_fn):
    """Write via a temp file + fsync + atomic rename: a crash mid-write can
    never leave a truncated output presented as current."""
    tmp = f"{path}.tmp-{os.getpid()}"
    try:
        with open(tmp, "w", newline="") as f:
            write_fn(f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


def _remove_stale(*paths):
    """A failed rerun must never leave a prior run's outputs presented as
    current (review: a stale green CSV is worse than none)."""
    for p in paths:
        if os.path.exists(p):
            os.unlink(p)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--evidence", required=True)
    ap.add_argument("--out-csv", required=True)
    ap.add_argument("--out-manifest", required=True)
    ap.add_argument("--expect-count", type=int, required=True)
    args = ap.parse_args()

    with open(args.evidence) as f:
        m = json.load(f)

    try:
        validate_manifest(m)
    except Fatal as e:
        _remove_stale(args.out_csv, args.out_manifest)
        print(f"FATAL: {e}", file=sys.stderr)
        return 2

    if len(m["identities"]) != args.expect_count:
        _remove_stale(args.out_csv, args.out_manifest)
        print(f"FATAL: expected {args.expect_count} identities, got "
              f"{len(m['identities'])}", file=sys.stderr)
        return 2

    decisions = [classify(row) for row in m["identities"]]
    counts = {}
    for d in decisions:
        counts[d["class"]] = counts.get(d["class"], 0) + 1

    unresolved = [d for d in decisions if d["class"] == "UNRESOLVED"]
    manifest = {
        "schema": "v1-01-adjudication/1",
        "status": "FAILED-D03-unresolved" if unresolved else "RESOLVED",
        "evidence_schema": m["schema"],
        "source": m.get("source"),
        "constants": m["constants"],
        "reserve_map": m.get("reserve_map"),
        "byte_identity": m["byte_identity"],
        "ledgers": m["ledgers"],
        "counts": counts,
        "rows": decisions,
    }
    if unresolved:
        # D-03: report only — manifest for review, no CSV. Any prior run's
        # CSV is removed so a stale green adjudication is never presented
        # as current.
        _remove_stale(args.out_csv)
        _atomic_write(args.out_manifest,
                      lambda f: (json.dump(manifest, f, indent=2),
                                 f.write("\n")))
        for d in unresolved:
            print(f"UNRESOLVED {identity_key(d['identity'])}: {d['reason']}",
                  file=sys.stderr)
        print(f"D-03 gate failed: {len(unresolved)} unresolved; no CSV "
              "emitted", file=sys.stderr)
        return 3

    def write_csv(f):
        w = csv.writer(f, lineterminator="\n")
        w.writerow(CSV_COLUMNS)
        for d in sorted(decisions, key=lambda d: identity_key(d["identity"])):
            ident = d["identity"]
            w.writerow([
                ident["address"], ident["protocol"], ident["contract"],
                ident["asset_id"], ident["position_type"], ident["ledger"],
                d["class"], d["proof_leg"], d["event_variants_at_L"],
                d["E_bound"], d["E_how"], d["S_ledger"], d["S_variant"],
                d["final_bucket_share"], d["old_share_amount"],
                d["share_matches_old"], d["W_ledger"], d["W_verified"],
                d["reason"],
            ])

    _atomic_write(args.out_csv, write_csv)
    _atomic_write(args.out_manifest,
                  lambda f: (json.dump(manifest, f, indent=2),
                             f.write("\n")))
    print(f"resolved {len(decisions)} rows: "
          + ", ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    return 0


if __name__ == "__main__":
    sys.exit(main())

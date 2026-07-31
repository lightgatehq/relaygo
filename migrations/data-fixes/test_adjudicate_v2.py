#!/usr/bin/env python3
"""Unit tests + boundary fixtures for adjudicate-evicted-window-v2.py.

Run:  python3 -m unittest test_adjudicate_v2 -v   (from migrations/data-fixes/)
Fixtures are generated into testdata/ by:  python3 test_adjudicate_v2.py --write-fixtures
and committed; tests load the committed files and run the classifier as a
subprocess, asserting exit codes (0 resolved, 2 validation failure,
3 unresolved) and classes.

Boundary coverage (packet P1.1 / sprint 01-PLAN Task 1):
  L == E (eviction-at-L boundary must NOT be a ghost),
  E < L < S (strict ghost interval, A-01 legs 1+2),
  L == S (restore at the row ledger),
  same-ledger restore+update (folded final image decides the share),
  absent S (no restore/live post-image after L),
  old-empty-R restore (old CSV had no restore_R; chain shows restore at L),
  A-01 leg fixtures: legs (1)+(2) via ghost_strict_interval; leg (3) is
  dropped (bucket snapshots not practically available — see classifier
  docstring), so it has no fixture; leg (4) history-archive hot-archive
  fingerprint via hot_archive_ghost (untouched-since-W ghost),
  hot_archive_live_at_early (entry not yet archived at the pre-L
  checkpoint — refusal), hot_archive_absent (entry missing from the hot
  archive — refusal), hot_archive_overrides_s_event (leg 4 outranks the
  TTL-assumption-dependent legs 1+2), hot_archive_refusal_binding (a
  non-decisive leg-4 observation refuses even when legs 1+2 would ghost).
Mutation tests: mutating a source digest or the event order is fatal (D-03);
leg-(4) shape mutations (LIVE key, lastModified != W, value mismatch,
early checkpoint not before L) refuse to classify.
Generator safeguards: a truncated input fails the mandatory expect-count
with no outputs written; a failed rerun removes any prior run's CSV (and
manifest, for pre-manifest failures) so a stale green adjudication is
never presented as current.
"""

import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
CLASSIFIER = os.path.join(HERE, "adjudicate-evicted-window-v2.py")
TESTDATA = os.path.join(HERE, "testdata")

_spec = importlib.util.spec_from_file_location("adjudicate_v2", CLASSIFIER)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
evidence_integrity = _mod.evidence_integrity

ADDR = "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF"
POOL = "CCCCIQSDILITHMM7PBSLVDT5MISSY7R26MNZXCX4H7J5JQ5FPIYOGYFS"
ASSET = "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA"
KEY = "aa" * 32
V_W = "bb" * 32
V_R = "bb" * 32  # restored image == W image (ghost bound)
V_R2 = "cc" * 32  # different image (intervening write)
MAX_TTL = 3_110_400


def digest(n):
    return f"{n:064x}"


def base_evidence():
    return {
        "schema": "v1-01-evidence/1",
        "constants": {"maxEntryTTL": MAX_TTL, "minPersistentTTL": 2_073_600},
        "source": {"base_url": "fixture", "config_sha256": digest(9)},
        "byte_identity": {"runs": 2, "identical": True, "ledger_count": 3},
        "reserve_map": {"map": {POOL: {ASSET: 0}}, "anchor": [],
                        "provenance": "fixture"},
        "ledgers": {
            "1000": {"object_key": "P/1000.xdr.zst",
                     "raw_zst_sha256": digest(1000),
                     "batch_xdr_sha256": digest(10000),
                     "lcm_xdr_sha256": digest(100000),
                     "header_hash": digest(1000000),
                     "previous_hash": digest(1000001), "close_time": 1},
            "5000000": {"object_key": "P/5000000.xdr.zst",
                        "raw_zst_sha256": digest(5000),
                        "batch_xdr_sha256": digest(50000),
                        "lcm_xdr_sha256": digest(500000),
                        "header_hash": digest(5000000),
                        "previous_hash": digest(5000001), "close_time": 2},
            "9000000": {"object_key": "P/9000000.xdr.zst",
                        "raw_zst_sha256": digest(9000),
                        "batch_xdr_sha256": digest(90000),
                        "lcm_xdr_sha256": digest(900000),
                        "header_hash": digest(9000000),
                        "previous_hash": digest(9000001), "close_time": 3},
        },
    }


def identity(L, W, events_L, w_event, s_event, restore_R=None, share="777"):
    return {
        "identity": {"address": ADDR, "protocol": "blend", "contract": POOL,
                     "asset_id": ASSET, "position_type": "collateral",
                     "ledger": L},
        "reserve_index": 0,
        "entry_key_sha256": KEY,
        "old_row": {"share_amount": share, "asset_amount": "778",
                    "last_write_W": W, "restore_R": restore_R},
        "events_at_L": events_L,
        "w_event": w_event,
        "s_event": s_event,
    }


def ev(order, variant, vsha, share="777"):
    return {"order": order, "site": f"tx{order}.op0", "variant": variant,
            "key_sha256": KEY, "value_sha256": vsha, "bucket_share": share}


def hot_obs(cp, disposition, last_modified=None, vsha=None, share="777"):
    """One hot-archive checkpoint observation (A-01 leg 4 evidence)."""
    return {"checkpoint": cp, "has_url": "fixture", "has_sha256": digest(cp),
            "has_current_ledger": cp,
            "buckets": [{"hash": digest(cp + 1), "url": "fixture",
                         "raw_gz_sha256": digest(cp + 2), "raw_gz_bytes": 100,
                         "xdr_sha256": digest(cp + 1),
                         "content_hash_verified": True}],
            "disposition": disposition, "last_modified": last_modified,
            "live_until": None, "value_sha256": vsha, "key_sha256": KEY,
            "bucket_share": share}


def with_hot_archive(row, observations):
    row["hot_archive"] = {"archive_base_url": "fixture",
                          "observations": observations}
    return row


def fixtures():
    L = 5_000_000
    W = 1_000
    S = 9_000_000
    w_evt = {"ledger": W, "variant": "UPDATED", "value_sha256": V_W}
    f = {}
    e = base_evidence()
    e["identities"] = [identity(L, W, [ev(0, "RESTORED", V_R)], w_evt, None,
                                restore_R=L)]
    f["restore_at_L"] = (e, 0, {"VALID_RESTORE": 1})

    e = base_evidence()
    e["identities"] = [identity(L, W, [ev(0, "RESTORED", V_R, share="777"),
                                       ev(1, "UPDATED", V_R2, share="888")],
                                w_evt, None, restore_R=L)]
    f["restore_update_same_ledger"] = (e, 0, {"VALID_RESTORE": 1})

    e = base_evidence()
    e["identities"] = [identity(L, W, [ev(0, "UPDATED", V_W)], w_evt, None,
                                restore_R=L)]
    f["live_at_L"] = (e, 0, {"VALID_LIVE": 1})

    # E < L < S: L - W = 4,999,000 > maxEntryTTL; restored image == W image.
    e = base_evidence()
    e["identities"] = [identity(L, W, [], w_evt,
                                {"ledger": S, "variant": "RESTORED",
                                 "value_sha256": V_R},
                                restore_R=S)]
    f["ghost_strict_interval"] = (e, 0, {"GHOST": 1})

    # L == E boundary: L - W == maxEntryTTL exactly -> leg (1) cannot prove
    # strict E < L; must not classify GHOST.
    e = base_evidence()
    e["identities"] = [identity(W + MAX_TTL, W, [], w_evt,
                                {"ledger": S, "variant": "RESTORED",
                                 "value_sha256": V_R},
                                restore_R=S)]
    f["boundary_L_eq_E"] = (e, 3, {"UNRESOLVED": 1})

    e = base_evidence()
    e["identities"] = [identity(L, W, [], w_evt, None, restore_R=None)]
    f["absent_S"] = (e, 3, {"UNRESOLVED": 1})

    # Old CSV had no restore_R; chain shows the restore exactly at L.
    e = base_evidence()
    e["identities"] = [identity(L, W, [ev(0, "RESTORED", V_R)], w_evt, None,
                                restore_R=None)]
    f["old_empty_R_restore"] = (e, 0, {"VALID_RESTORE": 1})

    # First live post-image after L is an ordinary write: entry live at L
    # but no post-image at L -> outside the strict classes.
    e = base_evidence()
    e["identities"] = [identity(L, W, [], w_evt,
                                {"ledger": S, "variant": "UPDATED",
                                 "value_sha256": V_R2},
                                restore_R=S)]
    f["ordinary_S"] = (e, 3, {"UNRESOLVED": 1})

    # Restored image differs from the W image: unaccounted intervening write.
    e = base_evidence()
    e["identities"] = [identity(L, W, [], w_evt,
                                {"ledger": S, "variant": "RESTORED",
                                 "value_sha256": V_R2},
                                restore_R=S)]
    f["intervening_write"] = (e, 3, {"UNRESOLVED": 1})

    # A-01 leg (4): ARCHIVED at the last checkpoint before L (4,999,999) and
    # at the checkpoint containing L (5,000,063), both lastModified == W with
    # the W-image value -> untouched since W, E <= 4,999,999 < L -> GHOST.
    e = base_evidence()
    e["identities"] = [with_hot_archive(
        identity(L, W, [], w_evt, None, restore_R=None),
        [hot_obs(4_999_999, "ARCHIVED", W, V_W),
         hot_obs(5_000_063, "ARCHIVED", W, V_W)])]
    f["hot_archive_ghost"] = (e, 0, {"GHOST": 1})

    # Leg (4) refusal: not yet archived at the pre-L checkpoint (an
    # extension or late eviction leaves the entry live at 4,999,999);
    # archived only at the checkpoint containing L cannot bound E < L.
    e = base_evidence()
    e["identities"] = [with_hot_archive(
        identity(L, W, [], w_evt, None, restore_R=None),
        [hot_obs(4_999_999, "ABSENT"),
         hot_obs(5_000_063, "ARCHIVED", W, V_W)])]
    f["hot_archive_live_at_early"] = (e, 3, {"UNRESOLVED": 1})

    # Leg (4) refusal: entry missing from the hot archive at both
    # checkpoints (purged or never evicted) — never force a classification.
    e = base_evidence()
    e["identities"] = [with_hot_archive(
        identity(L, W, [], w_evt, None, restore_R=None),
        [hot_obs(4_999_999, "ABSENT"),
         hot_obs(5_000_063, "ABSENT")])]
    f["hot_archive_absent"] = (e, 3, {"UNRESOLVED": 1})

    # Leg (4) precedence: this row ALSO has a legs-(1+2)-decisive s_event
    # (RESTORED at S with the W image), but attached hot-archive evidence
    # outranks the TTL-assumption-dependent legs.
    e = base_evidence()
    e["identities"] = [with_hot_archive(
        identity(L, W, [], w_evt,
                 {"ledger": S, "variant": "RESTORED", "value_sha256": V_R},
                 restore_R=S),
        [hot_obs(4_999_999, "ARCHIVED", W, V_W),
         hot_obs(5_000_063, "ARCHIVED", W, V_W)])]
    f["hot_archive_overrides_s_event"] = (e, 0, {"GHOST": 1})

    # Leg (4) refusal is binding: legs (1)+(2) alone would ghost this row,
    # but the attached hot-archive evidence is non-decisive (not archived
    # at the pre-L checkpoint), so the row is UNRESOLVED — never demoted
    # back to the assumption-dependent legs.
    e = base_evidence()
    e["identities"] = [with_hot_archive(
        identity(L, W, [], w_evt,
                 {"ledger": S, "variant": "RESTORED", "value_sha256": V_R},
                 restore_R=S),
        [hot_obs(4_999_999, "ABSENT"),
         hot_obs(5_000_063, "ARCHIVED", W, V_W)])]
    f["hot_archive_refusal_binding"] = (e, 3, {"UNRESOLVED": 1})
    for e, _, _ in f.values():
        e["integrity_sha256"] = evidence_integrity(e)
    return f


def run_classifier(evidence, expect_count, td=None):
    if td is None:
        with tempfile.TemporaryDirectory() as t:
            return run_classifier(evidence, expect_count, t)
    ep = os.path.join(td, "e.json")
    with open(ep, "w") as fh:
        json.dump(evidence, fh)
    cmd = [sys.executable, CLASSIFIER, "--evidence", ep,
           "--out-csv", os.path.join(td, "c.csv"),
           "--out-manifest", os.path.join(td, "m.json"),
           "--expect-count", str(expect_count)]
    p = subprocess.run(cmd, capture_output=True, text=True)
    counts, rows = {}, []
    csv_exists = os.path.exists(os.path.join(td, "c.csv"))
    mp = os.path.join(td, "m.json")
    if os.path.exists(mp):
        with open(mp) as fh:
            m = json.load(fh)
        counts, rows = m["counts"], m["rows"]
    return p.returncode, counts, csv_exists, rows


class TestBoundaries(unittest.TestCase):
    def test_fixtures(self):
        for name, (e, code, counts) in fixtures().items():
            with self.subTest(fixture=name):
                rc, got, csv_exists, _ = run_classifier(e, expect_count=1)
                self.assertEqual(rc, code, name)
                self.assertEqual(got, counts, name)
                self.assertEqual(csv_exists, code == 0, name)

    def test_committed_fixtures_match(self):
        for name, (e, _, _) in fixtures().items():
            path = os.path.join(TESTDATA, f"{name}.json")
            with self.subTest(fixture=name):
                self.assertTrue(os.path.exists(path),
                                f"missing committed fixture {path}; run "
                                "test_adjudicate_v2.py --write-fixtures")
                with open(path) as fh:
                    self.assertEqual(json.load(fh), e,
                                     f"committed fixture {name}.json stale; "
                                     "regenerate with --write-fixtures")

    def test_digest_mutation_fatal(self):
        e, _, _ = fixtures()["ghost_strict_interval"]
        e["ledgers"]["1000"]["lcm_xdr_sha256"] = digest(123456)
        rc, _, _, _ = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 2)

    def test_event_order_mutation_fatal(self):
        e, _, _ = fixtures()["restore_update_same_ledger"]
        e["identities"][0]["events_at_L"] = list(
            reversed(e["identities"][0]["events_at_L"]))
        # Even with a recomputed integrity root (i.e. the tamperer "fixes"
        # the hash), the order violation itself is fatal.
        e["integrity_sha256"] = evidence_integrity(e)
        rc, _, _, _ = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 2)

    def test_duplicate_identity_fatal(self):
        e, _, _ = fixtures()["restore_at_L"]
        e["identities"].append(e["identities"][0])
        e["integrity_sha256"] = evidence_integrity(e)
        rc, _, _, _ = run_classifier(e, expect_count=2)
        self.assertEqual(rc, 2)

    def test_expect_count_mismatch_fatal(self):
        e, _, _ = fixtures()["restore_at_L"]
        rc, _, _, _ = run_classifier(e, expect_count=58)
        self.assertEqual(rc, 2)

    def test_missing_byte_identity_fatal(self):
        e, _, _ = fixtures()["restore_at_L"]
        e["byte_identity"] = {"runs": 1, "identical": False}
        rc, _, _, _ = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 2)

    def test_bucket_absent_unresolved(self):
        e, _, _ = fixtures()["restore_at_L"]
        e["identities"][0]["events_at_L"][0]["bucket_share"] = None
        e["integrity_sha256"] = evidence_integrity(e)
        rc, counts, _, _ = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 3)
        self.assertEqual(counts, {"UNRESOLVED": 1})

    def test_w_unverified_unresolved(self):
        e, _, _ = fixtures()["ghost_strict_interval"]
        e["identities"][0]["w_event"] = None
        e["integrity_sha256"] = evidence_integrity(e)
        rc, counts, _, _ = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 3)
        self.assertEqual(counts, {"UNRESOLVED": 1})

    def _leg4_mutation(self, mutate):
        e, _, _ = fixtures()["hot_archive_ghost"]
        obs = e["identities"][0]["hot_archive"]["observations"]
        mutate(obs)
        e["integrity_sha256"] = evidence_integrity(e)
        rc, counts, _, _ = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 3)
        self.assertEqual(counts, {"UNRESOLVED": 1})

    def test_leg4_live_key_refuses(self):
        self._leg4_mutation(lambda obs: obs[1].update(
            disposition="LIVE", last_modified=None, value_sha256=None))

    def test_leg4_last_modified_mismatch_refuses(self):
        self._leg4_mutation(lambda obs: obs[0].update(last_modified=4242))

    def test_leg4_value_mismatch_refuses(self):
        self._leg4_mutation(lambda obs: obs[1].update(value_sha256=V_R2))

    def test_leg4_no_checkpoint_before_L_refuses(self):
        self._leg4_mutation(lambda obs: obs.pop(0))

    def test_leg4_unverified_bucket_fatal(self):
        e, _, _ = fixtures()["hot_archive_ghost"]
        e["identities"][0]["hot_archive"]["observations"][0]["buckets"][0][
            "content_hash_verified"] = False
        e["integrity_sha256"] = evidence_integrity(e)
        rc, _, _, _ = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 2)

    def test_leg4_precedence_proof_leg(self):
        e, _, _ = fixtures()["hot_archive_overrides_s_event"]
        rc, _, csv_exists, rows = run_classifier(e, expect_count=1)
        self.assertEqual(rc, 0)
        self.assertTrue(csv_exists)
        self.assertEqual(rows[0]["class"], "GHOST")
        self.assertEqual(rows[0]["proof_leg"],
                         "A01-leg4:hot-archive-fingerprint")

    def test_truncated_input_fatal_no_output(self):
        # Two distinct identities (different L), then drop one: the
        # mandatory expect-count must fail loudly and write nothing.
        e, _, _ = fixtures()["hot_archive_ghost"]
        r2, _, _ = fixtures()["restore_at_L"]
        second = r2["identities"][0]
        second["identity"] = dict(second["identity"], ledger=9_000_000)
        e["identities"].append(second)
        e["integrity_sha256"] = evidence_integrity(e)
        with tempfile.TemporaryDirectory() as td:
            rc, _, csv_exists, _ = run_classifier(e, expect_count=2, td=td)
            self.assertEqual(rc, 0)
            self.assertTrue(csv_exists)
            e["identities"].pop()
            e["integrity_sha256"] = evidence_integrity(e)
            rc, _, csv_exists, _ = run_classifier(e, expect_count=2, td=td)
            self.assertEqual(rc, 2)
            self.assertFalse(csv_exists)
            self.assertFalse(os.path.exists(os.path.join(td, "m.json")))

    def test_failed_rerun_removes_stale_csv(self):
        # A successful run leaves a green CSV; a poisoned rerun (digest
        # mutation) must remove it rather than leave it presented as
        # current.
        with tempfile.TemporaryDirectory() as td:
            e, _, _ = fixtures()["hot_archive_ghost"]
            rc, _, csv_exists, _ = run_classifier(e, expect_count=1, td=td)
            self.assertEqual(rc, 0)
            self.assertTrue(csv_exists)
            bad, _, _ = fixtures()["hot_archive_ghost"]
            bad["ledgers"]["1000"]["lcm_xdr_sha256"] = digest(424242)
            rc, _, csv_exists, _ = run_classifier(bad, expect_count=1, td=td)
            self.assertEqual(rc, 2)
            self.assertFalse(csv_exists)
            self.assertFalse(os.path.exists(os.path.join(td, "m.json")))

    def test_unresolved_rerun_removes_stale_csv(self):
        # An unresolved rerun writes a FAILED-status manifest and removes
        # the prior green CSV.
        with tempfile.TemporaryDirectory() as td:
            e, _, _ = fixtures()["hot_archive_ghost"]
            rc, _, csv_exists, _ = run_classifier(e, expect_count=1, td=td)
            self.assertEqual(rc, 0)
            self.assertTrue(csv_exists)
            bad, _, _ = fixtures()["hot_archive_absent"]
            rc, counts, csv_exists, _ = run_classifier(bad, expect_count=1,
                                                       td=td)
            self.assertEqual(rc, 3)
            self.assertEqual(counts, {"UNRESOLVED": 1})
            self.assertFalse(csv_exists)
            with open(os.path.join(td, "m.json")) as fh:
                self.assertEqual(json.load(fh)["status"],
                                 "FAILED-D03-unresolved")


if __name__ == "__main__":
    if "--write-fixtures" in sys.argv:
        os.makedirs(TESTDATA, exist_ok=True)
        for name, (e, _, _) in fixtures().items():
            with open(os.path.join(TESTDATA, f"{name}.json"), "w") as fh:
                json.dump(e, fh, indent=2)
                fh.write("\n")
        print(f"wrote {len(fixtures())} fixtures to {TESTDATA}")
    else:
        unittest.main()

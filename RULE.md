# RULE v3: contract-version enforcement, both engines

This file is the rule the code enforces, with amendments A1-A7 folded in:
A7 ("no-trust runs stop on a refusal"), the blend comet row, the two A7
condition-2 cases and the A5 status line are the latest additions.

## Unchanged from v2

- (a) Trust is bound to the cursor write. A stored build is trusted at a
  start only if the builds marker names the cursor's ledger AND its
  generation (cursor xmin, bound_generation).
- Seed exit codes: 0 ok, 1 failed, 2 usage, 3 UNVERIFIED (a watched
  contract not verified), 4 REFUSED.
- A refusal of a protocol's own shared contract (router, factory, root,
  manager, vault, oracle, backstop) holds that protocol.

v3 REPLACES every exclusion and readmission clause of v2: (b), (c), T5, T10,
T11 and T12.

## The rules

**E1. An exclusion belongs to the one contract that failed.**
- A contract fails its own check when its build is unknown or unapproved.
- A pool also fails when a contract it READS FROM (A1) has failed.
- Only the failed contract is excluded.
- An exclusion never covers a pool, token or share token that anything else
  also uses: another pool, configured or discovered, or a shared role.
- Each pool is judged on its own, by the contracts it reads from, never by
  an earlier verdict about another pool.

**A1. "Reads from" is exact.** A contract counts only if our fold uses its
storage or events to produce a number we store. Merely being listed as an
asset does not count. The list:

| protocol | role | reads from? | what it feeds | on refusal |
|---|---|---|---|---|
| blend | pool | YES: storage (Config, ResList, ResConfig, ResData, Positions, EmisData, Backstop, Auction) and events | positions, reserves, rates, activity | configured: HOLD; discovered: exclude the pool |
| blend | backstop | YES: storage (PoolBalance, UserBalance, UEmisData) | backstop shares, positions | HOLD |
| blend | oracle, oracle_feed | YES: storage (prices, Reflector rounds) | reserve USD prices | HOLD |
| blend | factory | YES: `deploy` events | the set of pools folded | HOLD |
| blend | asset (reserve SACs) | NO: the instance is read for symbol and name only; balances are discarded, and decimals come from the pool's ResConfig | labels, no number | WATCHED: no exclusion, no hold |
| blend [Rust] | comet | NO: no comet is configured or owned; LP supply and reserves are not read | none | WATCHED |
| blend [Go #183] | comet | YES: storage AllTokenVec, AllRecordData (Record.balance), TotalShares (lidapters 9c994fa blend/state_comet.go) | backstop LP value: blend_backstop_snapshots BLND/USDC amounts and USD value, backstop position USD values, deposited USD and net APY | HOLD |
| aquarius | pool | YES: storage (reserves, TotalShares, fees, amp, rewards, Position) and events | reserves, supply, positions | configured: HOLD; discovered: exclude the pool |
| aquarius | share_token | YES: storage `Balance` | LP positions | of a configured pool: HOLD; of a discovered pool used by no other pool: exclude it and its pool; used by any other pool: HOLD |
| aquarius | router | YES: events (swap, deposit, withdraw, claim) | activity amounts | HOLD |
| aquarius | asset (reward AQUA, pool tokens) | NO: address only | none | WATCHED |
| soroswap | pair (pool) | YES: storage (reserves, TotalSupply, Balance) and events | reserves, supply, LP | configured: HOLD; discovered: exclude the pair |
| soroswap | factory | YES: storage PairAddressesNIndexed and `new_pair` events | the set of pairs folded | HOLD |
| soroswap | router | NO: its storage is skipped and its events produce no activity | none | WATCHED |
| phoenix (Rust) | pool, lp_token, stake | YES: storage (shares, reserves, CONFIG, Balance, BondingInfo) and events | reserves, LP, stake | configured: HOLD; discovered and unshared: exclude that contract and its pool |
| phoenix (Rust) | factory | YES: pool discovery | the set of pools folded | HOLD |
| phoenix (Rust) | multihop | NO: bookkeeping keys only | none | WATCHED |
| fxdao | vault | YES: storage (Vault, VaultIndex, VaultsInfo) | collateral, debt, index | HOLD |

The table is the same for Go and Rust wherever a protocol exists in both,
except where a row names its lines in brackets: such a row holds only for
the lines it names (Go #183 = this tree, adapters at 9c994fa; Rust = the
Rust engine). The blend comet is the one such row: this Go line reads it.

A role not listed under "reads from" for a protocol is never checked as a
dependency of that protocol's pools. A token issuer upgrading such a token
cannot stop a protocol.

### WATCHED (A1)

The relay does not check watched roles. The incident job does.
- Relay, both engines: a watched contract is not bound to the version gate.
  Its build is never checked, and it never excludes, holds or degrades
  anything. No number stops.
- The incident job reads each watched contract's build from the chain on
  its normal schedule. An unknown build files ONE issue, naming the
  protocol, the contract, the role, the build and the ledger.
- The job's list of watched contracts is GENERATED from the table above (a
  generator script, plus a test that the list matches the table). Versions
  are covered on every protocol. A watched contract is never a silent gap.
- Guard test, both engines: a role that a fold reads (its storage or its
  events feed a stored number) cannot be listed as WATCHED. If a fold starts
  reading one, the role moves to "reads from" and the relay checks it.

**E2. Configured or pinned contracts are never skipped.**
- If a configured or pinned contract fails, or a contract it reads from
  fails, its protocol HOLDS, loudly: health is not healthy, there is an
  incident, and the contract, the reason and the ledger are named.
- A configured pool's parts are never excluded on another contract's
  account.

**A2.** A hold stops ONE protocol. The other protocols keep folding. The API
keeps serving, and shows the held protocol's age (its last folded ledger and
close time).

**E3. An exclusion starts at the START of the window in which the refusal was
seen.**
- The window is the span after the last ledger at which the contract's build
  was verified, up to the ledger where the refusal was found.
- A refusal at an instance write during a fold: the window is that ledger.
- A refusal found by a read at a start: the window starts at the first
  ledger after the last verified one.
- Rust records the window start, never its end.

**A3.** A refusal found by a read at a start can find rows of that contract
already stored inside the window, between the last verified ledger and now.
Those rows are:
- named and counted, per contract, in the start's report and in health;
- reported as UNVERIFIED;
- never served as verified;
- never silently kept, and never deleted automatically.

They stay until the offline return (E5) replaces them, or an operator
removes them.

**E4. A build row stored for an excluded contract is never trust.**
- No start, seed, restore or re-fold uses it as verified.
- An excluded contract's stored rows do not count toward the marker.

**A4. Evidence.**
- The build at ledger L is what the LEDGER DATA shows at L: the last instance
  write at or before L.
- An RPC entry whose last change is after the cursor is not evidence for the
  cursor.
- If RPC and ledger data disagree, the contract is UNVERIFIED.
- If one ledger has two instance writes of a contract, EVERY one must be
  approved, not only the last.

**E5. There is NO live readmission.**
- No running relay lifts an exclusion. There is no `--readmit` and no
  automatic return.
- A pinned start, an approval or a restart, alone or combined, keeps every
  exclusion in force as of start-1.
- To come back:
  1. A release approves the version.
  2. That contract is re-folded from a ledger before E3's start.
  3. The re-fold is certified (row and parity check).
  4. The result is loaded.

**A5. The load is the only thing that ends an exclusion.**
- In ONE transaction it writes the certified rows, a build read fresh at the
  load ledger, and the end of the exclusion.
- There is no gap between the re-fold's end and the live cursor. An overlap
  check proves it: the re-fold covers the live cursor's ledger, and the rows
  of the overlap are equal.

**E6. Runs that do not write gold, or that skip ranges, never store or bind
trust.**
- This covers gold_writes=false (sprint), chunked or parallel runs, partial
  backfills, and pinned starts past the cursor.
- These runs write no build row, no tombstone, no exclusion record, no hold
  frontier and no builds marker.
- The next writing start re-verifies everything: its marker is unbound.

**A6.** An unbound marker with RPC down HOLDS, which is correct. It must not
surprise an operator: any run that leaves the marker unbound prints, at its
END, that the next start needs a seed step (`seed-builds`) before it can
fold.

**A7. No-trust runs stop on a refusal.** (Named amendment to E6.)
- WHICH runs are no-trust (exactly these four):
  1. a start past the ledger after the cursor (start > cursor + 1);
  2. a window that ends before the cursor (end < cursor, a back-fill);
  3. a chunked or parallel run (more than one chunk);
  4. a run that writes no gold (gold_writes=false).
- Every other run binds trust. In particular a re-fold window that starts
  at or before cursor + 1 and ends at or past the cursor binds trust, and so
  do a resume from the cursor, the live follow and a version hold's
  catch-up.
- Code path: only the replay path makes a store that binds no trust (Go:
  `Service.runReplay`, `bindsNoTrust`; the live follow never reaches it).
- A no-trust run may neither hold nor exclude (both are trust, E6). When it
  meets a refused build it STOPS, before it writes the hold or the
  exclusion:
  1. it exits non-zero (Go: exit 5);
  2. its message names the contract, its build hash, the ledger, the reason,
     why the run binds no trust, and what to run instead: the seed step
     (`seed-builds`), then one normal start that writes gold, from the
     cursor, in one range;
  3. nothing from the refused ledger on is committed: no trust row (build
     rows, tombstones, exclusion records, hold frontiers, builds marker,
     cursor bindings), no cursor row and no gold row at or past that ledger.
     Ledgers before it may be committed (they are E6 writes, and the next
     writing start re-verifies);
  4. a normal run never takes this path: it HOLDS (or excludes, per E1) as
     before, and does not stop;
  5. the Rust engine behaves the same.

**A7, condition 2: two cases.**
- A discovered pool at an address the gate already binds to another role is
  refused for its role, not for a build. Its message says "build not read"
  and names the contract, both roles (the bound one and the discovered one),
  the factory where the record names it, the pools involved, the ledger and
  what to run instead. No extra read is made for the message.
- A missing build says "has no build on record". Every other stop names the
  build hash.
- In the Rust engine the batch folds (`aquarius-fold`, `soroswap-fold`,
  `phoenix-fold`, `fxdao-fold`) are no-trust runs. They stop on any refusal
  they would hold or exclude.

**A5 status: no path ends an exclusion, in either engine.**
- There is no load yet. No running relay, seed step or restart lifts an
  exclusion (E5), so A5's overlap check has nothing to guard.
- Evidence: Rust `an_excluded_pool_stays_excluded_across_a_restart_and_a_pin`
  (crates/cli/tests/follow_versions.rs; `--readmit` is refused, and no
  `readmitted` row is written); Go `TestRecordedTwiceExclusionStaysThroughARefold`.
- Rollout prerequisite: the load that ends an exclusion (`load-exclusion`,
  both engines, one design, with the overlap check) must be reviewed READY
  before enforcement goes live. Protocols do upgrade (Aquarius at 65,860,011).

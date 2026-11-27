# Gang batch scheduler — design notes

This document explains the choices behind the implementation and argues the two
points the requirements single out. Package layout:

| Package            | Responsibility |
|--------------------|----------------|
| `clock`            | The injectable `Clock` interface plus `ManualClock` (tests) and `RealClock` (a production convenience the scheduler itself never uses). |
| `eventlog`         | Append-only, versioned, checksummed log: framing, replay, torn-tail truncation, version gate. |
| `scheduler`        | The core `Scheduler` type: `Submit`, `Cancel`, `Finish`, `Tick`, read-only queries, recovery, and the resource invariant. |

No third-party dependency is used; everything runs in memory and temp dirs.

---

## 1. State machine

A group is in exactly one of `waiting`, `running`, `completed`, `cancelled`.
"Holding k of n members" is not a state of its own: it is a modifier of
`waiting`, and it is bounded by the reservation limit. The only visible
transitions are:

```
submit ─▶ waiting ──(all members fit in one cycle)──▶ running ──Finish──▶ completed
   │           │  ▲                                        │
   │           │  └────── reservation limit reached ───────┘ (rollback)
   │           └───────────── Cancel ──────────────▶ cancelled ◀── Cancel ─┘
   └───────────── Cancel ─────────────────────────────▶ cancelled
```

A group never has a "fully reserved but not running" observable: `Tick` places
members and, in the same locked cycle, appends the `run` record and marks the
group running. Recovery applies the same rule to a log torn between the final
`reserve` and the `run` record (see §5).

---

## 2. Timing: reservation limit starts at the first successful reserve

The limit is measured **from the first member's successful reserve**, not from
submission. The deadline is `firstReserveAt + limit`, and the cooldown after a
rollback is `rollbackAt + limit`. Both are stored as absolute Unix-nanosecond
timestamps, so a restart computes the same deadlines rather than re-timing them.

Why not submission time? Consider the acceptance input, which is the concrete
counter-example asked for:

> Two 4-CPU nodes, R1 (3 CPUs, ends at t=8) and R2 (3 CPUs, ends at t=20), both
> priority 100, submitted at t=0. Group A (priority 0, two 3-CPU members, limit
> 30s) submitted at t=0. Group B (priority 5, two 3-CPU members, limit 30s)
> submitted at t=12.

With submission-based timing, A's deadline is t=0+30=30 and B's is t=12+30=42.
At t=20, R2 releases n2 and B (higher priority) takes one slot; A takes the
other. At t=30 A rolls back even though it had only been *waiting for a slot*
for 10 seconds, and B — whose own deadline is still 12 seconds away and which
needs the slot A just vacated — runs at t=30. A, the lower-priority group, has
now been starved by a timer that charged it for the 8 seconds it spent queued
behind a 100-priority reservation it was never allowed to use. Symmetrically,
if the numbers were reversed so that the *higher*-priority group had waited
longer in the queue before getting its first slot, submission timing would roll
it back early and delay the group that actually holds the scarce resource.

First-reserve timing charges a group only for the time it has actually
prevented someone else from running. On the same input this yields the required
trace: A reserves at t=8 (deadline 38), B at t=20 (deadline 50), A rolls back at
38 exactly when it has held a slot for 30 seconds, B completes at 38, and A —
cooling until 68 — runs at 68.

Expiry is inclusive: `firstReserveAt + limit == now` counts as expired, so a
Tick exactly at the deadline rolls the group back.

---

## 3. Placement failure: stop the group's cycle, do not skip ahead

When a member does not fit, the group stops placing for that cycle and later
groups are processed normally. Members are placed strictly in index order, so a
group never holds member *i+1* while member *i* is unplaced.

The alternative — continue trying later members — is rejected because it lets a
group hold small members indefinitely while waiting for a big one. Concrete
input:

> One 4-CPU node. Group G has members `[4 CPUs, 1 CPU, 1 CPU]`. Another group H
> already holds 3 CPUs on that node.

Under "continue on failure", G cannot place member 0 (needs 4, only 1 free), so
it would skip ahead and reserve the two 1-CPU members, consuming the node's
last CPU. Now G holds 2 of 3 members and waits for member 0 forever (no node can
ever free 4 CPUs while G itself pins the last 1). Its reservation expires, rolls
back, cools down, tries again, grabs the two 1-CPU slots again, and repeats
indefinitely — a livelock in which G permanently occupies small resources while
never being able to start. With stop-at-first-failure, G reserves nothing until
member 0 can be placed, so the node's residual capacity stays available to
groups that can actually run. Stopping also preserves the "prefix of members"
shape that makes the hold set a simple ordered list and keeps recovery
validation trivial.

---

## 4. Ordering within a Tick

`Tick` runs three phases in a fixed order, all under the scheduler lock:

1. **Rollback** groups whose deadline has been reached. Freed resources are
   immediately available later in the same Tick.
2. **Cooldown expiry** — derived from the absolute cooldown end, not mutated
   state; a group with `cooldownEnd > now` is skipped in phase 3 and does not
   block lower-priority groups.
3. **Placement** in priority-descending, submission-ascending order. Groups are
   sorted by `(priority desc, submitSeq asc)`, so ties are always resolved by
   submission order, never by map iteration.

Because phases 1 and 3 are in the same Tick, the moment "A's deadline == B's
completion == now" is handled identically no matter which call exposed it: the
rollback happens first, then placement sees the free resource. The
`TestSameInstantRollbackCooldownAndPlacement` test constructs B finishing at
t=68 (exactly A's cooldown end) and asserts A runs at 68 whether `Finish` or
`Tick` comes first.

Idempotence: a `Tick` at a clock reading that is not greater than the last Tick
instant, with no mutation in between, is a no-op — no state change, no record.
A `Tick` at the same instant *after* a mutation (Submit/Cancel/Finish) does re-run
placement, which is what makes the "Finish at the same instant" case correct and
what lets a freshly recovered process make progress. A clock that goes backwards
is ignored.

---

## 5. Log format and recovery

Header: `GANGLOG v1`. Each record: `‹length› ‹crc32-hex› ‹json›\n`.

- **Version gate**: a header with a version above the current one makes `Open`
  return `ErrUnsupportedVersion`; the file is opened `O_RDWR` but never
  written or truncated before the check, so its contents are untouched.
- **Torn tail**: a final record with no terminating newline, or whose framing
  is physically incomplete (bad length/checksum), is dropped on replay and the
  file is truncated back to the end of the last complete record before any
  append. A *complete-looking* record with intact framing but an unknown type or
  a semantic violation is a hard `ErrCorruptLog`, never silently dropped.
- **Torn between last reserve and run**: if a group's log ends with all
  members reserved and no `run` record, recovery treats it as running, timestamped
  at the last reserve's time. This mirrors the online path, where the reserve
  and run happen in the same cycle; the recovery also appends the missing `run`
  record so the file is self-consistent.
- **Downtime**: if a group held a partial reservation whose deadline passed while
  the process was down, recovery records that rollback *at the deadline*
  (`Time = firstReserveAt + limit`) with `cooldownEnd = deadline + limit`. So a
  restart at t=45 in the acceptance scenario restores A already rolled back at
  38 with a cooldown to 68, never re-timed to 75.
- **Legacy**: a `rollback` record without `cooldown_end` (older files) gets the
  cooldown filled from the group's reservation limit.
- **Last Tick instant**: recovery sets the "already ticked at" instant to the
  latest reserve/rollback/run/complete/cancel time, so a Tick at recovery time is
  a no-op, matching the live process.

Node capacity is external configuration, not logged: the caller must supply the
same nodes after restart. The scheduler validates on replay that no reserve
exceeds a node's capacity.

---

## 6. Credentials (the open question, and the choice)

**Decision: credentials are *not* written to the log.** They live only in
memory on the group. Rationale: the log is a file that may be copied, tailed, or
shipped to log aggregation, and a pull credential in it is a standing secret
with no expiry. Keeping it out of the file means a leaked log cannot be used to
pull images. Consequences, all observable and tested:

- The credential never appears in a log byte, a `Record` field, an error
  message, or any `String()` output (`GroupInfo`, `NodeInfo`).
- After a restart, `Credential(name)` returns `""` for every group; the caller
  rebinds with `BindCredential(name, cred)` using the group name it already
  knows. This is the documented trade-off: recovery restores scheduling state
  but not secrets.
- A group's credential is cleared when it completes or is cancelled.

Errors never echo the credential because validation messages name the group and
the offending demand only.

---

## 7. Invariant and observability

Invariant, checked after every operation (including every error path, in tests
and via `Scheduler.Verify`):

> For every node, `free == capacity − (sum of running and reserved holds)`, and
> `free ≥ 0`.

A group is never left partially released: `Cancel` and `Finish` release all of
its holds in one locked step and clear them from memory, and a rollback does the
same. `Snapshot`, `Group`, `Node` expose free capacity, held member count, held
CPUs/GiB, and absolute `CooldownEnd`, so a test can compare live state to a state
rebuilt from a copy of the log, item for item — `TestRebuildMatchesLiveAtEveryStep`
does exactly that after every step, including a failing `Finish`.

`Submit` validates duplicate names and any member demand exceeding every node's
capacity before it logs or mutates anything, returning `ErrDuplicateGroup` /
`ErrUnsatisfiable` (wrapped, so `errors.Is` works) and leaving zero state behind.

---

## 8. Concurrency

All public operations take one scheduler mutex for their full duration. `Cancel`
and a `Tick` that would turn the same group running therefore cannot interleave:
either `Cancel` wins (the group is never running and holds nothing) or `Tick`
wins (the group runs, then `Cancel` releases everything). The start-barrier test
`TestCancelRaceWithRunTransition` interleaves them 300 times and checks, each
time, that both nodes are back at capacity and that the log never contains a
`run` after a `cancel`.

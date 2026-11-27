# gang-batch-scheduler

An in-process **gang scheduler**: a job group's members enter the running state
together or hold nothing at all. Partial reservations are only legal inside a
time limit, and the constraint survives a crash/restart through an append-only
event log.

No third-party dependencies. Time comes from an injectable clock; the scheduler
never reads the system clock, never sleeps and never starts a timer.

## Layout

| Package | Contents |
|---|---|
| `clock` | `Clock` interface, `ManualClock` (hand-advanced test clock), `RealClock` |
| `eventlog` | versioned, length + CRC-framed append-only log; replay, torn-tail truncation, version gate |
| `scheduler` | `Scheduler` with `Submit`, `Cancel`, `Finish`, `Tick` and read-only queries |

## Usage

```go
nodes := []scheduler.Node{{Name: "n1", CPUs: 4, MemGiB: 8}, {Name: "n2", CPUs: 4, MemGiB: 8}}
clk := clock.NewManualClock(0)                 // or clock.RealClock{}
s, err := scheduler.New(nodes, clk, "/var/lib/gang/events.log")

s.Submit(scheduler.GroupSpec{
    Name: "train", Priority: 5,
    Members:            []scheduler.Member{{CPUs: 3, MemGiB: 4}, {CPUs: 3, MemGiB: 4}},
    ReservationSeconds: 30,
    Credential:         "pull-secret",       // memory only, never logged
})

// Drive the scheduler from an external loop; one call per cycle.
for { if err := s.Tick(); err != nil { /* handle */ }; /* advance clock / sleep outside */ }
```

`Tick` is the only operation that places resources. It runs, in a fixed order:
expired-reservation rollback → cooldown expiry → placement (priority high to
low, submission order within a priority). Repeated `Tick`s at the same instant
with no intervening change are no-ops.

Read-only views: `Group(name)`, `Node(name)`, `Snapshot()`, `Verify()` (checks
the per-node `free == capacity − occupancy ≥ 0` invariant).

## Behaviour in one paragraph

Members are placed in index order onto the first node by name that fits;
placement for a group stops at the first member that does not fit, and later
groups are still processed. A successful placement is a reservation whose
resources are deducted immediately. When all members are reserved the group
runs in the same cycle. The reservation limit starts at the group's **first
successful reserve**, not at submission. A group that expires rolls back, releases
everything, and is skipped for one further limit period ("cooldown"). `Cancel`
works in every live state and never leaves a partial release.

## Durability

The log records submit / reserve / rollback / run / complete / cancel, each with
an absolute timestamp. Recovery replays it and uses the logged absolute times:
a restart at t=45 never re-times a cooldown to t=75. A torn final record is
dropped and the file truncated back to the last complete record; a log written by
a newer version is refused without modifying the file. See [DESIGN.md](DESIGN.md)
for the trade-offs, including why credentials are deliberately not persisted.

## Tests

```
go test -race ./...
```

They cover the specification's worked example end to end, restart at t=45, a
restart torn between a group's last reserve and its run record, torn/legacy/newer
logs, same-instant rollback vs cooldown vs placement, cancellation racing the
run transition, every failure-path invariant, and a randomized run cross-checked
against a rebuild from the log.

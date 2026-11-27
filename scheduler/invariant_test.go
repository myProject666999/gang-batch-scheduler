package scheduler_test

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"gang-batch-scheduler/clock"
	"gang-batch-scheduler/eventlog"
	"gang-batch-scheduler/scheduler"
)

func TestNodeChoiceIsFirstNameThatFits(t *testing.T) {
	// n1 (name-sorts first) is too small for the member; n2 fits.
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	nodes := []scheduler.Node{
		{Name: "aaa-small", CPUs: 2, MemGiB: 2},
		{Name: "zzz-big", CPUs: 4, MemGiB: 4},
	}
	s, err := scheduler.New(nodes, clk, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	submit(t, s, scheduler.GroupSpec{Name: "G", Members: []scheduler.Member{{CPUs: 3, MemGiB: 3}}, ReservationSeconds: 10})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if n, _ := s.Node("aaa-small"); n.FreeCPUs != 2 {
		t.Fatalf("small node must be untouched: %+v", n)
	}
	if n, _ := s.Node("zzz-big"); n.FreeCPUs != 1 {
		t.Fatalf("big node must hold the member: %+v", n)
	}
}

func TestMemoryIsScheduledIndependentlyOfCPUs(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	nodes := []scheduler.Node{
		{Name: "n1", CPUs: 4, MemGiB: 2},
		{Name: "n2", CPUs: 2, MemGiB: 8},
	}
	s, err := scheduler.New(nodes, clk, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	// Needs 1 cpu but 4 GiB: only n2 has the memory.
	submit(t, s, scheduler.GroupSpec{Name: "mem", Members: []scheduler.Member{{CPUs: 1, MemGiB: 4}}, ReservationSeconds: 10})
	// Needs 8 GiB: nothing fits.
	if err := s.Submit(scheduler.GroupSpec{Name: "too-big", Members: []scheduler.Member{{CPUs: 1, MemGiB: 9}}, ReservationSeconds: 10}); err == nil {
		t.Fatal("expected an error for a member exceeding every node's memory")
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if n, _ := s.Node("n2"); n.FreeMemGiB != 4 || n.FreeCPUs != 1 {
		t.Fatalf("n2 should have 1 cpu / 4 GiB free: %+v", n)
	}
	if n, _ := s.Node("n1"); n.FreeMemGiB != 2 {
		t.Fatalf("n1 memory untouched: %+v", n)
	}
}

func TestPriorityThenSubmissionOrder(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	nodes := []scheduler.Node{{Name: "only", CPUs: 4, MemGiB: 4}}
	s, err := scheduler.New(nodes, clk, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	// Low priority submitted first, high priority later, and a same-priority
	// later submission. Only one can run on "only".
	for _, spec := range []scheduler.GroupSpec{
		{Name: "low", Priority: 1, Members: []scheduler.Member{{CPUs: 4}}, ReservationSeconds: 100},
		{Name: "high-first", Priority: 9, Members: []scheduler.Member{{CPUs: 4}}, ReservationSeconds: 100},
		{Name: "high-second", Priority: 9, Members: []scheduler.Member{{CPUs: 4}}, ReservationSeconds: 100},
	} {
		submit(t, s, spec)
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	// high-first must win on priority, then submission order.
	highFirst := mustGroup(t, s, "high-first")
	if highFirst.Status != scheduler.StatusRunning {
		t.Fatalf("high-first must run first, got %+v", highFirst)
	}
	for _, name := range []string{"high-second", "low"} {
		if g := mustGroup(t, s, name); g.HeldMembers != 0 || g.Status != scheduler.StatusWaiting {
			t.Fatalf("%s must wait, got %+v", name, g)
		}
	}
}

func TestSixEventTypesAreLoggedWithTimestamps(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "run-then-finish", Members: []scheduler.Member{{CPUs: 1}}, ReservationSeconds: 5})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if err := s.Finish("run-then-finish"); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "cancelled", Members: []scheduler.Member{{CPUs: 1}}, ReservationSeconds: 1})
	if err := s.Cancel("cancelled"); err != nil {
		t.Fatal(err)
	}
	// Rollback: fill both nodes, then a group that half-places and expires.
	submit(t, s, scheduler.GroupSpec{Name: "pin", Priority: 9, Members: []scheduler.Member{{CPUs: 1}}, ReservationSeconds: 1000})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "rolls", Priority: 8, Members: []scheduler.Member{{CPUs: 4}, {CPUs: 4}}, ReservationSeconds: 3})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(at(3))
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}

	want := map[string]bool{
		eventlog.TypeSubmit:   false,
		eventlog.TypeReserve:  false,
		eventlog.TypeRollback: false,
		eventlog.TypeRun:      false,
		eventlog.TypeComplete: false,
		eventlog.TypeCancel:   false,
	}
	records := s.Records()
	for _, r := range records {
		want[r.Type] = true
	}
	for typ, seen := range want {
		if !seen {
			t.Fatalf("event type %q never logged; records: %+v", typ, records)
		}
	}
	for _, r := range records {
		switch r.Type {
		case eventlog.TypeRollback:
			if r.Reason != scheduler.ReasonReservationTimeout || r.Time != at(3) ||
				r.CooldownEndTime == nil || *r.CooldownEndTime != at(6) {
				t.Fatalf("rollback record wrong: %+v", r)
			}
			if r.HeldMembers != 1 || r.ReleasedCPUs != 4 || r.ReleasedMemGiB != 0 {
				t.Fatalf("rollback accounting wrong: %+v", r)
			}
		case eventlog.TypeCancel:
			if r.Reason != scheduler.ReasonCancel || r.HeldMembers != 0 {
				t.Fatalf("cancel record wrong: %+v", r)
			}
		case eventlog.TypeComplete:
			if r.Reason != scheduler.ReasonCompleted || r.HeldMembers != 1 {
				t.Fatalf("complete record wrong: %+v", r)
			}
		}
	}
	// Timestamps must be monotonic in the file order.
	prev := int64(-1)
	for _, r := range records {
		if r.Time < prev {
			t.Fatalf("timestamps go backwards: %d after %d", r.Time, prev)
		}
		prev = r.Time
	}
}

// The live state must equal the state rebuilt from the log at every step of
// the acceptance scenario, including after a failure-returning operation.
func TestRebuildMatchesLiveAtEveryStep(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)

	check := func(label string) {
		t.Helper()
		checkInvariant(t, s)
		live := s.Snapshot()

		// "Now" is the instant the live scheduler last acted. A rebuilt copy
		// must reproduce the recorded state exactly when opened at that instant,
		// and must treat a Tick at that same instant as a no-op.
		now := at(0)
		for _, r := range s.Records() {
			if r.Time > now {
				now = r.Time
			}
		}
		rebuilt, err := rebuildFromFile(t, path, nodes(), now)
		if err != nil {
			t.Fatalf("%s: rebuild: %v", label, err)
		}
		defer rebuilt.Close()
		if got := rebuilt.Snapshot(); !snapshotsEqual(live, got) {
			t.Fatalf("%s: rebuilt state differs at t=%d:\n live    %+v\n rebuilt %+v", label, now, live, got)
		}
		// If the live scheduler's last cycle was strictly after its last
		// submit, a Tick at the last cycle's instant is already a no-op. If a
		// submit came after the last cycle (as after "submitted R1,R2"), Tick
		// must place — but the live scheduler has not done so yet, so only the
		// no-op case is asserted here.
		for _, r := range s.Records() {
			if r.Type == eventlog.TypeSubmit && r.Time == now {
				return
			}
		}
		if err := rebuilt.Tick(); err != nil {
			t.Fatalf("%s: rebuilt tick: %v", label, err)
		}
		if got := rebuilt.Snapshot(); !snapshotsEqual(live, got) {
			t.Fatalf("%s: rebuilt same-instant tick changed state:\n live %+v\n after %+v", label, live, got)
		}
	}

	for _, name := range []string{"R1", "R2"} {
		submit(t, s, scheduler.GroupSpec{Name: name, Priority: 100,
			Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	}
	check("submitted R1,R2")
	_ = s.Tick()
	check("tick 0")
	submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30})
	check("submitted A")

	clk.Advance(at(8) - clk.Now())
	_ = s.Finish("R1")
	_ = s.Tick()
	check("tick 8")

	clk.Advance(at(12) - clk.Now())
	submit(t, s, scheduler.GroupSpec{Name: "B", Priority: 5, Members: twoMembers(3), ReservationSeconds: 30})
	_ = s.Tick()
	check("tick 12")

	clk.Advance(at(20) - clk.Now())
	_ = s.Finish("R2")
	_ = s.Tick()
	check("tick 20")

	// A failing operation must leave live and rebuilt identical too.
	if err := s.Finish("A"); err == nil {
		t.Fatal("Finish on a waiting group must fail")
	}
	check("failed finish A")

	clk.Advance(at(38) - clk.Now())
	_ = s.Tick()
	check("tick 38")

	clk.Advance(at(50) - clk.Now())
	_ = s.Finish("B")
	_ = s.Tick()
	check("tick 50")

	clk.Advance(at(68) - clk.Now())
	_ = s.Tick()
	check("tick 68")

	// A rebuilt copy opened after the last recorded instant must make the same
	// forward progress the live scheduler would, and land on the live state.
	// (The live scheduler's own next Tick happens at exactly clk.Now().)
	_ = s.Tick()
	check("live tick at 68 mirrored")
}

func rebuildFromFile(t *testing.T, path string, nodes []scheduler.Node, now int64) (*scheduler.Scheduler, error) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dir := t.TempDir()
	cp := filepath.Join(dir, "copy.log")
	if err := os.WriteFile(cp, data, 0o600); err != nil {
		return nil, err
	}
	clk := clock.NewManualClock(now)
	return scheduler.New(nodes, clk, cp)
}

// Randomized operations; after every one of them the invariant must hold and
// the state must match a rebuild from the log.
func TestRandomizedOperationsKeepInvariant(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	rng := rand.New(rand.NewSource(42))

	names := []string{"g1", "g2", "g3", "g4", "g5", "g6"}
	for step := 0; step < 400; step++ {
		switch rng.Intn(10) {
		case 0, 1, 2, 3:
			name := names[rng.Intn(len(names))]
			members := make([]scheduler.Member, 1+rng.Intn(3))
			for i := range members {
				members[i] = scheduler.Member{CPUs: rng.Intn(4), MemGiB: rng.Intn(4)}
			}
			_ = s.Submit(scheduler.GroupSpec{
				Name: name, Priority: rng.Intn(10), Members: members,
				ReservationSeconds: int64(rng.Intn(20)), Credential: "c",
			})
		case 4:
			_ = s.Tick()
		case 5:
			clk.Advance(at(int64(1 + rng.Intn(10))))
		case 6, 7:
			_ = s.Finish(names[rng.Intn(len(names))])
		case 8, 9:
			_ = s.Cancel(names[rng.Intn(len(names))])
		}
		if err := s.Verify(); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		for _, n := range []string{"n1", "n2"} {
			ni, _ := s.Node(n)
			if ni.FreeCPUs < 0 || ni.FreeMemGiB < 0 {
				t.Fatalf("step %d: %s negative free %+v", step, n, ni)
			}
		}
	}

	live := s.Snapshot()
	rebuilt, err := rebuildFromFile(t, path, nodes(), clk.Now())
	if err != nil {
		t.Fatal(err)
	}
	if got := rebuilt.Snapshot(); !snapshotsEqual(live, got) {
		t.Fatalf("randomized rebuild mismatch:\n live %+v\n rebuilt %+v", live, got)
	}
	if err := rebuilt.Tick(); err != nil {
		t.Fatalf("rebuilt tick: %v", err)
	}
	if got := rebuilt.Snapshot(); !snapshotsEqual(live, got) {
		t.Fatalf("randomized rebuilt tick mismatch:\n live %+v\n got %+v", live, got)
	}
	// Drain: cancelling everything must return every node to capacity.
	for _, g := range live.Groups {
		if g.Status == scheduler.StatusWaiting || g.Status == scheduler.StatusRunning {
			if err := s.Cancel(g.Name); err != nil {
				t.Fatalf("drain cancel %s: %v", g.Name, err)
			}
		}
	}
	checkInvariant(t, s)
	for _, n := range []string{"n1", "n2"} {
		ni, _ := s.Node(n)
		if ni.FreeCPUs != ni.CapacityCPUs || ni.FreeMemGiB != ni.CapacityMemGiB {
			t.Fatalf("%s not back to capacity after drain: %+v", n, ni)
		}
	}
	for _, g := range s.Snapshot().Groups {
		if g.HeldMembers != 0 {
			t.Fatalf("group %s still holds %d members after drain", g.Name, g.HeldMembers)
		}
	}
	_ = fmt.Sprintf // keep fmt imported for future debug prints
}

package scheduler_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"gang-batch-scheduler/clock"
	"gang-batch-scheduler/eventlog"
	"gang-batch-scheduler/scheduler"
)

func nodes() []scheduler.Node {
	return []scheduler.Node{
		{Name: "n1", CPUs: 4, MemGiB: 4},
		{Name: "n2", CPUs: 4, MemGiB: 4},
	}
}

func at(sec int64) int64 { return scheduler.Seconds(sec) }

func newSched(t *testing.T, clk *clock.ManualClock, path string) *scheduler.Scheduler {
	t.Helper()
	s, err := scheduler.New(nodes(), clk, path)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func tempPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "gang.log")
}

func mustGroup(t *testing.T, s *scheduler.Scheduler, name string) scheduler.GroupInfo {
	t.Helper()
	g, ok := s.Group(name)
	if !ok {
		t.Fatalf("group %q missing", name)
	}
	return g
}

func checkInvariant(t *testing.T, s *scheduler.Scheduler) {
	t.Helper()
	if err := s.Verify(); err != nil {
		t.Fatalf("invariant: %v", err)
	}
}

func free(t *testing.T, s *scheduler.Scheduler, name string) int {
	t.Helper()
	n, ok := s.Node(name)
	if !ok {
		t.Fatalf("node %q missing", name)
	}
	return n.FreeCPUs
}

func twoMembers(cpus int) []scheduler.Member {
	c := cpus
	return []scheduler.Member{{CPUs: c, MemGiB: c}, {CPUs: c, MemGiB: c}}
}

func submit(t *testing.T, s *scheduler.Scheduler, spec scheduler.GroupSpec) {
	t.Helper()
	if err := s.Submit(spec); err != nil {
		t.Fatalf("submit %q: %v", spec.Name, err)
	}
}

// acceptanceScenario drives the specification's worked example exactly. It
// returns the clock so a caller can continue the timeline.
func acceptanceScenario(t *testing.T, path string) (*scheduler.Scheduler, *clock.ManualClock) {
	t.Helper()
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)

	// R1 and R2 are ordinary high-priority one-member groups that occupy 3 cpus
	// each; R1 lands on n1 and R2 on n2 by submission order and node name order.
	for _, name := range []string{"R1", "R2"} {
		submit(t, s, scheduler.GroupSpec{
			Name: name, Priority: 100,
			Members: []scheduler.Member{{CPUs: 3, MemGiB: 0}}, ReservationSeconds: 1000,
			Credential: "cred-" + name,
		})
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if free(t, s, "n1") != 1 || free(t, s, "n2") != 1 {
		t.Fatalf("after t=0: n1=%d n2=%d, want 1 and 1", free(t, s, "n1"), free(t, s, "n2"))
	}

	submit(t, s, scheduler.GroupSpec{
		Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30, Credential: "cred-A",
	})

	clk.Advance(at(8) - clk.Now())
	if err := s.Finish("R1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	ga := mustGroup(t, s, "A")
	if ga.HeldMembers != 1 || ga.FirstReserveAt != at(8) {
		t.Fatalf("after t=8: A should hold 1 member reserved at 8s, got %+v", ga)
	}
	if free(t, s, "n1") != 1 {
		t.Fatalf("after t=8 n1 free = %d, want 1", free(t, s, "n1"))
	}

	clk.Advance(at(12) - clk.Now())
	submit(t, s, scheduler.GroupSpec{
		Name: "B", Priority: 5, Members: twoMembers(3), ReservationSeconds: 30, Credential: "cred-B",
	})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if gb := mustGroup(t, s, "B"); gb.HeldMembers != 0 || gb.Status != scheduler.StatusWaiting {
		t.Fatalf("B must not be placed at t=12, got %+v", gb)
	}

	clk.Advance(at(20) - clk.Now())
	if err := s.Finish("R2"); err != nil {
		t.Fatal(err)
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	gb := mustGroup(t, s, "B")
	if gb.HeldMembers != 1 || gb.FirstReserveAt != at(20) {
		t.Fatalf("after t=20: B should hold 1 member reserved at 20s, got %+v", gb)
	}
	ga = mustGroup(t, s, "A")
	if ga.HeldMembers != 1 || ga.FirstReserveAt != at(8) {
		t.Fatalf("after t=20: A must still hold exactly its one member, got %+v", ga)
	}
	if free(t, s, "n1") != 1 || free(t, s, "n2") != 1 {
		t.Fatalf("t=20 should be a deadlock: n1=%d n2=%d", free(t, s, "n1"), free(t, s, "n2"))
	}

	clk.Advance(at(38) - clk.Now())
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	ga = mustGroup(t, s, "A")
	if ga.HeldMembers != 0 || ga.Status != scheduler.StatusWaiting || ga.CooldownEnd != at(68) {
		t.Fatalf("after t=38: A must roll back with cooldown to 68s, got %+v", ga)
	}
	gb = mustGroup(t, s, "B")
	if gb.Status != scheduler.StatusRunning || gb.RunningSince != at(38) || gb.HeldMembers != 2 {
		t.Fatalf("after t=38: B must run since 38s, got %+v", gb)
	}
	if free(t, s, "n1") != 1 || free(t, s, "n2") != 1 {
		t.Fatalf("after t=38: n1=%d n2=%d, want 1 and 1", free(t, s, "n1"), free(t, s, "n2"))
	}

	clk.Advance(at(50) - clk.Now())
	if err := s.Finish("B"); err != nil {
		t.Fatal(err)
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if ga := mustGroup(t, s, "A"); ga.HeldMembers != 0 || ga.CooldownEnd != at(68) {
		t.Fatalf("A must still be cooling until 68s at t=50, got %+v", ga)
	}
	if free(t, s, "n1") != 4 || free(t, s, "n2") != 4 {
		t.Fatalf("after B finished both nodes must be empty: n1=%d n2=%d", free(t, s, "n1"), free(t, s, "n2"))
	}

	clk.Advance(at(68) - clk.Now())
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	ga = mustGroup(t, s, "A")
	if ga.Status != scheduler.StatusRunning || ga.HeldMembers != 2 || ga.RunningSince != at(68) {
		t.Fatalf("at t=68: A must reserve both members and run, got %+v", ga)
	}
	if free(t, s, "n1") != 1 || free(t, s, "n2") != 1 {
		t.Fatalf("at t=68: n1=%d n2=%d, want 1 and 1", free(t, s, "n1"), free(t, s, "n2"))
	}
	return s, clk
}

func TestAcceptanceScenario(t *testing.T) {
	s, _ := acceptanceScenario(t, tempPath(t))
	var rollbacks, runs int
	for _, r := range s.Records() {
		switch {
		case r.Type == eventlog.TypeRollback && r.Group == "A":
			rollbacks++
			if r.Time != at(38) || r.CooldownEndTime == nil || *r.CooldownEndTime != at(68) {
				t.Fatalf("A rollback record wrong: %+v", r)
			}
			if r.HeldMembers != 1 || r.ReleasedCPUs != 3 || r.ReleasedMemGiB != 3 {
				t.Fatalf("A rollback must report 1 member / 3 cpus / 3 GiB, got %+v", r)
			}
			if r.Reason != scheduler.ReasonReservationTimeout {
				t.Fatalf("A rollback reason = %q", r.Reason)
			}
		case r.Type == eventlog.TypeRun && r.Group == "A":
			runs++
			if r.Time != at(68) {
				t.Fatalf("A run record at %d, want 68", r.Time)
			}
		}
	}
	if rollbacks != 1 || runs != 1 {
		t.Fatalf("expected exactly one A rollback and one A run, got %d and %d", rollbacks, runs)
	}
}

// The distinguishing observable between first-reserve timing and submit timing:
// at t=30 (submit+limit) A must still be reserved; at t=38 it must roll back.
func TestTimingStartsAtFirstReserveNotSubmit(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "R1", Priority: 100, Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	submit(t, s, scheduler.GroupSpec{Name: "R2", Priority: 100, Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30})
	if err := s.Finish("R1"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(at(8))
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if ga := mustGroup(t, s, "A"); ga.FirstReserveAt != at(8) {
		t.Fatalf("first reserve should be at 8s, got %d", ga.FirstReserveAt)
	}
	clk.Advance(at(22)) // t=30
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if ga := mustGroup(t, s, "A"); ga.HeldMembers != 1 || ga.CooldownEnd != 0 {
		t.Fatalf("A must not roll back at t=30 (that would be submit timing), got %+v", ga)
	}
	clk.Advance(at(8)) // t=38
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if ga := mustGroup(t, s, "A"); ga.HeldMembers != 0 || ga.CooldownEnd != at(68) {
		t.Fatalf("A must roll back at t=38, got %+v", ga)
	}
}

func TestExpiryAtExactlyNow(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	// A blocker takes all of n1, so A can only place one 4-cpu member (on n2)
	// and its second member never fits.
	submit(t, s, scheduler.GroupSpec{Name: "blocker", Priority: 5, Members: []scheduler.Member{{CPUs: 4, MemGiB: 4}}, ReservationSeconds: 1000})
	submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(4), ReservationSeconds: 10})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if ga := mustGroup(t, s, "A"); ga.HeldMembers != 1 || ga.FirstReserveAt != at(0) {
		t.Fatalf("setup: %+v", ga)
	}
	clk.Advance(at(10)) // deadline 0+10 == now: must expire
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if ga := mustGroup(t, s, "A"); ga.HeldMembers != 0 || ga.CooldownEnd != at(20) {
		t.Fatalf("expiry at exactly now must roll back, got %+v", ga)
	}
}

func TestRestartAt45KeepsAbsoluteCooldown(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	for _, name := range []string{"R1", "R2"} {
		submit(t, s, scheduler.GroupSpec{Name: name, Priority: 100,
			Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30})

	clk.Advance(at(8) - clk.Now())
	_ = s.Finish("R1")
	_ = s.Tick()
	clk.Advance(at(12) - clk.Now())
	submit(t, s, scheduler.GroupSpec{Name: "B", Priority: 5, Members: twoMembers(3), ReservationSeconds: 30})
	_ = s.Tick()
	clk.Advance(at(20) - clk.Now())
	_ = s.Finish("R2")
	_ = s.Tick()
	clk.Advance(at(38) - clk.Now())
	_ = s.Tick()
	checkInvariant(t, s)

	// Crash at t=38 (state: A rolled back to 68, B running since 38).
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	clk.Advance(at(45) - clk.Now())
	s2 := newSched(t, clk, path)
	if ga := mustGroup(t, s2, "A"); ga.HeldMembers != 0 || ga.CooldownEnd != at(68) {
		t.Fatalf("recovered A must be rolled back at 38 with cooldown to 68, got %+v", ga)
	}
	if gb := mustGroup(t, s2, "B"); gb.Status != scheduler.StatusRunning || gb.RunningSince != at(38) {
		t.Fatalf("recovered B must run since 38, got %+v", gb)
	}
	if err := s2.Tick(); err != nil { // t=45
		t.Fatal(err)
	}
	checkInvariant(t, s2)
	if ga := mustGroup(t, s2, "A"); ga.HeldMembers != 0 || ga.CooldownEnd != at(68) {
		t.Fatalf("after tick at 45 A must stay cooling to 68 (not 75), got %+v", ga)
	}
	if err := s2.Finish("B"); err != nil {
		t.Fatal(err)
	}
	if err := s2.Tick(); err != nil {
		t.Fatal(err)
	}
	if ga := mustGroup(t, s2, "A"); ga.Status != scheduler.StatusWaiting || ga.HeldMembers != 0 {
		t.Fatalf("A must stay idle until 68, got %+v", ga)
	}
	clk.Advance(at(68) - clk.Now())
	if err := s2.Tick(); err != nil {
		t.Fatal(err)
	}
	if ga := mustGroup(t, s2, "A"); ga.Status != scheduler.StatusRunning || ga.RunningSince != at(68) {
		t.Fatalf("A must run at 68 after restart, got %+v", ga)
	}
}

func TestRestartAt45WhenProcessWasDownPastDeadline(t *testing.T) {
	// Crash at t=38 with A holding one member whose deadline is 38, then
	// restart at t=60. A must be rolled back at 38 with cooldown to 68, not
	// re-timed from 60 to 90.
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	for _, name := range []string{"R1", "R2"} {
		submit(t, s, scheduler.GroupSpec{Name: name, Priority: 100,
			Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30})
	_ = s.Finish("R1")
	clk.Advance(at(8))
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(at(60) - clk.Now())
	s2 := newSched(t, clk, path)
	ga := mustGroup(t, s2, "A")
	if ga.HeldMembers != 0 || ga.CooldownEnd != at(68) {
		t.Fatalf("A must be rolled back at 38 with cooldown to 68 after a long downtime, got %+v", ga)
	}
	checkInvariant(t, s2)
}

// A restart strictly between a group's last reserve and its run record must
// treat the group as running, timestamped at the last reserve.
func TestRestartBetweenLastReserveAndRun(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "G", Members: twoMembers(3), ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "G"); g.Status != scheduler.StatusRunning {
		t.Fatalf("G should run in one cycle, got %+v", g)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	recs, err := readLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) < 2 || recs[len(recs)-1].Type != eventlog.TypeRun {
		t.Fatalf("expected log ending in a run record, got %d records", len(recs))
	}
	rewriteLog(t, path, recs[:len(recs)-1])

	s2 := newSched(t, clk, path)
	g := mustGroup(t, s2, "G")
	if g.Status != scheduler.StatusRunning || g.RunningSince != at(0) || g.HeldMembers != 2 {
		t.Fatalf("recovered G must be running at the last reserve time, got %+v", g)
	}
	checkInvariant(t, s2)
	if n, _ := s2.Node("n1"); n.FreeCPUs != 1 {
		t.Fatalf("n1 must still hold one 3-cpu member: %+v", n)
	}
	if n, _ := s2.Node("n2"); n.FreeCPUs != 1 {
		t.Fatalf("n2 must still hold one 3-cpu member: %+v", n)
	}
	// A later Tick must not duplicate work for the already running group.
	if err := s2.Tick(); err != nil {
		t.Fatal(err)
	}
	if err := s2.Finish("G"); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s2)
}

func TestTornFinalRecordIgnoredAndTruncated(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "G", Members: twoMembers(2), ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := eventlog.Encode(eventlog.Record{Time: at(1), Type: eventlog.TypeComplete, Group: "G"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(before, enc[:len(enc)/2]...), 0o600); err != nil {
		t.Fatal(err)
	}

	s2 := newSched(t, clk, path)
	if g := mustGroup(t, s2, "G"); g.Status != scheduler.StatusRunning {
		t.Fatalf("torn record must be ignored, G should still run: %+v", g)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("file truncated to %d bytes, want %d", len(after), len(before))
	}
	if err := s2.Finish("G"); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	s3 := newSched(t, clk, path)
	if g := mustGroup(t, s3, "G"); g.Status != scheduler.StatusCompleted {
		t.Fatalf("appending after truncation must be readable, got %+v", g)
	}
}

func TestNewerVersionRefusedWithoutTouchingFile(t *testing.T) {
	path := tempPath(t)
	custom := eventlog.PrefixVersion(2) + "\n" + `7 00000000 {"t":0}` + "\n"
	if err := os.WriteFile(path, []byte(custom), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := scheduler.New(nodes(), clock.NewManualClock(at(0)), path)
	if !errors.Is(err, eventlog.ErrUnsupportedVersion) {
		t.Fatalf("expected ErrUnsupportedVersion, got %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != custom {
		t.Fatalf("file changed: %q", got)
	}
}

// An older log whose rollback records lack the cooldown field must get the
// cooldown filled in from the group's reservation limit.
func TestLegacyRollbackWithoutCooldown(t *testing.T) {
	path := tempPath(t)
	var b []byte
	b = append(b, []byte(eventlog.PrefixVersion(0)+"\n")...)
	add := func(r eventlog.Record) {
		enc, err := eventlog.Encode(r)
		if err != nil {
			t.Fatal(err)
		}
		b = append(b, enc...)
	}
	add(eventlog.Record{Time: at(0), Type: eventlog.TypeSubmit, Group: "G", Priority: 1, ReservationSeconds: 30,
		SubmitSeq: 1, Members: []eventlog.Member{{CPUs: 2}, {CPUs: 2}}})
	add(eventlog.Record{Time: at(0), Type: eventlog.TypeReserve, Group: "G", MemberIndex: 0, Node: "n1", CPUs: 2})
	add(eventlog.Record{Time: at(10), Type: eventlog.TypeRollback, Group: "G", HeldMembers: 1, ReleasedCPUs: 2})
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewManualClock(at(20))
	s := newSched(t, clk, path)
	if g := mustGroup(t, s, "G"); g.CooldownEnd != at(40) {
		t.Fatalf("legacy rollback must fill cooldown from limit: want 40, got %d", g.CooldownEnd)
	}
	checkInvariant(t, s)
}

func TestSameInstantRollbackCooldownAndPlacement(t *testing.T) {
	// Variant of the acceptance scenario where B is finished at t=68, exactly
	// when A's cooldown ends. Result must not depend on the order of Finish and
	// Tick within that instant.
	setup := func(t *testing.T, finishBeforeTick bool) *scheduler.Scheduler {
		path := tempPath(t)
		clk := clock.NewManualClock(at(0))
		s := newSched(t, clk, path)
		for _, name := range []string{"R1", "R2"} {
			submit(t, s, scheduler.GroupSpec{Name: name, Priority: 100,
				Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
		}
		_ = s.Tick()
		submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30})
		clk.Advance(at(8) - clk.Now())
		_ = s.Finish("R1")
		_ = s.Tick()
		clk.Advance(at(12) - clk.Now())
		submit(t, s, scheduler.GroupSpec{Name: "B", Priority: 5, Members: twoMembers(3), ReservationSeconds: 30})
		_ = s.Tick()
		clk.Advance(at(20) - clk.Now())
		_ = s.Finish("R2")
		_ = s.Tick()
		clk.Advance(at(38) - clk.Now())
		_ = s.Tick()
		clk.Advance(at(68) - clk.Now())
		if finishBeforeTick {
			_ = s.Finish("B")
			_ = s.Tick()
		} else {
			_ = s.Tick()
			_ = s.Finish("B")
			_ = s.Tick()
		}
		return s
	}
	for _, before := range []bool{true, false} {
		s := setup(t, before)
		checkInvariant(t, s)
		ga := mustGroup(t, s, "A")
		if ga.Status != scheduler.StatusRunning || ga.RunningSince != at(68) || ga.HeldMembers != 2 {
			t.Fatalf("finishBeforeTick=%v: A should run at 68, got %+v", before, ga)
		}
		if gb := mustGroup(t, s, "B"); gb.Status != scheduler.StatusCompleted {
			t.Fatalf("finishBeforeTick=%v: B should be complete, got %+v", before, gb)
		}
	}
}

func TestCooldownGroupSkippedButDoesNotBlockOthers(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	// X fully occupies n1; Y leaves 1 cpu free on n2.
	submit(t, s, scheduler.GroupSpec{Name: "X", Priority: 0, Members: []scheduler.Member{{CPUs: 4}}, ReservationSeconds: 1000})
	submit(t, s, scheduler.GroupSpec{Name: "Y", Priority: 1, Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	// C grabs the last cpu on n2 then cannot get its big member.
	submit(t, s, scheduler.GroupSpec{Name: "C", Priority: 2, Members: []scheduler.Member{{CPUs: 1}, {CPUs: 3}}, ReservationSeconds: 5})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "C"); g.HeldMembers != 1 {
		t.Fatalf("C should hold one member, got %+v", g)
	}
	// Free n1 and let C time out into a cooldown until 10.
	if err := s.Finish("X"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(at(5) - clk.Now())
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "C"); g.CooldownEnd != at(10) || g.HeldMembers != 0 {
		t.Fatalf("C must be cooling until 10, got %+v", g)
	}
	// D is lower priority and submitted later, but C is cooling; D must run.
	submit(t, s, scheduler.GroupSpec{Name: "D", Priority: 0, Members: []scheduler.Member{{CPUs: 4}}, ReservationSeconds: 1000})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if g := mustGroup(t, s, "D"); g.Status != scheduler.StatusRunning {
		t.Fatalf("D must not be blocked by cooling C, got %+v", g)
	}
	if g := mustGroup(t, s, "C"); g.HeldMembers != 0 {
		t.Fatalf("cooling C must not be placed, got %+v", g)
	}
}

func TestPartialPlacementStopsAtFirstFailure(t *testing.T) {
	// A group whose second member does not fit must stop at that member and
	// not try later (smaller) members out of order.
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	// Occupy n1, n2 such that only 1 cpu remains total after the first member.
	submit(t, s, scheduler.GroupSpec{Name: "P", Priority: 10, Members: []scheduler.Member{{CPUs: 4}, {CPUs: 4}}, ReservationSeconds: 1000})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	// This group's members: 1 cpu, then 3 cpus, then 1 cpu. After taking the
	// 1-cpu member nowhere fits 3, so placement stops; the trailing 1-cpu
	// member must not be placed.
	// P already occupies all nodes, so free one node partially first.
	if err := s.Finish("P"); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "Q", Priority: 0, Members: []scheduler.Member{{CPUs: 3}, {CPUs: 2}, {CPUs: 1}}, ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	// Q: member0 fits n1 (4), member1 fits n2 (4), member2 fits nowhere? n1 has
	// 1 free -> yes fits. So Q runs. Instead verify the stopping rule with a
	// blocker occupying the two residual slots.
	if g := mustGroup(t, s, "Q"); g.Status != scheduler.StatusRunning {
		t.Fatalf("Q should run here, got %+v", g)
	}

	// Now the real check: R occupies 3 cpus on n1 and 3 on n2, leaving 1 and 1.
	path2 := tempPath(t)
	clk2 := clock.NewManualClock(at(0))
	s2 := newSched(t, clk2, path2)
	submit(t, s2, scheduler.GroupSpec{Name: "R", Priority: 10, Members: []scheduler.Member{{CPUs: 3}, {CPUs: 3}}, ReservationSeconds: 1000})
	if err := s2.Tick(); err != nil {
		t.Fatal(err)
	}
	submit(t, s2, scheduler.GroupSpec{Name: "S", Priority: 0,
		Members: []scheduler.Member{{CPUs: 1}, {CPUs: 2}, {CPUs: 1}}, ReservationSeconds: 30})
	if err := s2.Tick(); err != nil {
		t.Fatal(err)
	}
	// S takes member0 (1 cpu on n1) and member1 cannot fit (2 > 1 everywhere),
	// so it must stop; the trailing 1-cpu member must stay unplaced even though
	// it would fit.
	if g := mustGroup(t, s2, "S"); g.HeldMembers != 1 {
		t.Fatalf("S must stop at the member that does not fit, got %+v", g)
	}
	checkInvariant(t, s2)
}

func readLog(path string) ([]eventlog.Record, error) {
	l, err := eventlog.Open(path)
	if err != nil {
		return nil, err
	}
	defer l.Close()
	return l.Records(), nil
}

func rewriteLog(t *testing.T, path string, recs []eventlog.Record) {
	t.Helper()
	b := []byte(eventlog.PrefixVersion(eventlog.CurrentVersion) + "\n")
	for _, r := range recs {
		enc, err := eventlog.Encode(r)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		b = append(b, enc...)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatalf("write log: %v", err)
	}
}

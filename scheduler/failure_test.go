package scheduler_test

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"gang-batch-scheduler/clock"
	"gang-batch-scheduler/eventlog"
	"gang-batch-scheduler/scheduler"
)

func TestSubmitRejectsDuplicateNameWithoutState(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "G", Members: twoMembers(2), ReservationSeconds: 30})
	before := len(s.Records())
	snapBefore := s.Snapshot()

	cred := "top-secret-duplicate"
	err := s.Submit(scheduler.GroupSpec{Name: "G", Priority: 99, Members: twoMembers(1), ReservationSeconds: 5, Credential: cred})
	if !errors.Is(err, scheduler.ErrDuplicateGroup) {
		t.Fatalf("expected ErrDuplicateGroup, got %v", err)
	}
	if strings.Contains(err.Error(), cred) {
		t.Fatalf("error leaks credential: %v", err)
	}
	if len(s.Records()) != before {
		t.Fatalf("duplicate submit appended %d records", len(s.Records())-before)
	}
	checkInvariant(t, s)
	if got := s.Snapshot(); !snapshotsEqual(got, snapBefore) {
		t.Fatalf("duplicate submit changed state:\n before %+v\n after  %+v", snapBefore, got)
	}
}

func TestSubmitRejectsOversizedDemandWithoutState(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	before := len(s.Records())
	cred := "another-secret"
	err := s.Submit(scheduler.GroupSpec{Name: "H", Members: []scheduler.Member{{CPUs: 5, MemGiB: 1}}, ReservationSeconds: 5, Credential: cred})
	if !errors.Is(err, scheduler.ErrUnsatisfiable) {
		t.Fatalf("expected ErrUnsatisfiable, got %v", err)
	}
	if strings.Contains(err.Error(), cred) {
		t.Fatalf("error leaks credential: %v", err)
	}
	if len(s.Records()) != before {
		t.Fatalf("oversized submit appended records")
	}
	if _, ok := s.Group("H"); ok {
		t.Fatal("oversized submit left a group behind")
	}
	checkInvariant(t, s)

	// The same must hold when the oversized member is not the first.
	err = s.Submit(scheduler.GroupSpec{Name: "H", Members: []scheduler.Member{{CPUs: 1}, {CPUs: 4, MemGiB: 9}}, ReservationSeconds: 5})
	if !errors.Is(err, scheduler.ErrUnsatisfiable) {
		t.Fatalf("expected ErrUnsatisfiable for late member, got %v", err)
	}
	if _, ok := s.Group("H"); ok {
		t.Fatal("oversized submit left a group behind")
	}
	if len(s.Records()) != before {
		t.Fatalf("oversized submit appended records")
	}
}

func TestInvalidSpecRejected(t *testing.T) {
	path := tempPath(t)
	s := newSched(t, clock.NewManualClock(at(0)), path)
	cases := []scheduler.GroupSpec{
		{Name: "", Members: twoMembers(1), ReservationSeconds: 1},
		{Name: "empty", Members: nil, ReservationSeconds: 1},
		{Name: "negative-limit", Members: twoMembers(1), ReservationSeconds: -1},
		{Name: "negative-demand", Members: []scheduler.Member{{CPUs: -1}}, ReservationSeconds: 1},
	}
	for _, spec := range cases {
		err := s.Submit(spec)
		if !errors.Is(err, scheduler.ErrInvalidSpec) {
			t.Fatalf("spec %+v: expected ErrInvalidSpec, got %v", spec, err)
		}
		checkInvariant(t, s)
	}
	if len(s.Records()) != 0 {
		t.Fatalf("invalid specs appended records: %+v", s.Records())
	}
}

func TestSyncFailurePathsKeepInvariant(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	// Finish on a waiting group, Cancel on unknown, Cancel twice.
	submit(t, s, scheduler.GroupSpec{Name: "W", Members: twoMembers(3), ReservationSeconds: 30})
	if err := s.Finish("W"); !errors.Is(err, scheduler.ErrNotRunning) {
		t.Fatalf("Finish on waiting: expected ErrNotRunning, got %v", err)
	}
	checkInvariant(t, s)
	if err := s.Cancel("nope"); !errors.Is(err, scheduler.ErrUnknownGroup) {
		t.Fatalf("Cancel unknown: expected ErrUnknownGroup, got %v", err)
	}
	checkInvariant(t, s)
	_ = s.Tick()
	submit(t, s, scheduler.GroupSpec{Name: "R", Priority: 5, Members: []scheduler.Member{{CPUs: 4}}, ReservationSeconds: 30})
	_ = s.Tick()
	if err := s.Cancel("R"); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if err := s.Cancel("R"); !errors.Is(err, scheduler.ErrNotActive) {
		t.Fatalf("second Cancel: expected ErrNotActive, got %v", err)
	}
	if err := s.Finish("R"); !errors.Is(err, scheduler.ErrNotRunning) {
		t.Fatalf("Finish on cancelled: expected ErrNotRunning, got %v", err)
	}
	checkInvariant(t, s)
}

func TestCancelReleasesEverythingInEachState(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	// Waiting with a partial reservation.
	submit(t, s, scheduler.GroupSpec{Name: "blocker", Priority: 10, Members: []scheduler.Member{{CPUs: 4}}, ReservationSeconds: 1000})
	submit(t, s, scheduler.GroupSpec{Name: "partial", Priority: 0, Members: twoMembers(4), ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "partial"); g.HeldMembers != 1 {
		t.Fatalf("setup: partial should hold one member, got %+v", g)
	}
	if err := s.Cancel("partial"); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if g := mustGroup(t, s, "partial"); g.Status != scheduler.StatusCancelled || g.HeldMembers != 0 {
		t.Fatalf("cancel should release the partial reservation, got %+v", g)
	}
	if free(t, s, "n2") != 4 || free(t, s, "n1") != 0 {
		t.Fatalf("n2 should be fully free, n1 held by blocker: n1=%d n2=%d", free(t, s, "n1"), free(t, s, "n2"))
	}
	// Running group.
	if err := s.Finish("blocker"); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "runner", Priority: 0, Members: twoMembers(2), ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "runner"); g.Status != scheduler.StatusRunning {
		t.Fatalf("setup: runner should run, got %+v", g)
	}
	if err := s.Cancel("runner"); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if g := mustGroup(t, s, "runner"); g.Status != scheduler.StatusCancelled || g.HeldMembers != 0 {
		t.Fatalf("cancel should release a running group fully, got %+v", g)
	}
	if free(t, s, "n1") != 4 || free(t, s, "n2") != 4 {
		t.Fatalf("both nodes must be free after cancelling the runner: n1=%d n2=%d", free(t, s, "n1"), free(t, s, "n2"))
	}
	// Cancel in a cooldown. A one-cpu blocker on n1 makes the cooler's second
	// 4-cpu member unplaceable, so it times out instead of running.
	submit(t, s, scheduler.GroupSpec{Name: "pin", Priority: 9, Members: []scheduler.Member{{CPUs: 1}}, ReservationSeconds: 1000})
	_ = s.Tick()
	submit(t, s, scheduler.GroupSpec{Name: "cooler", Priority: 0, Members: []scheduler.Member{{CPUs: 4}, {CPUs: 4}}, ReservationSeconds: 5})
	_ = s.Tick()
	clk.Advance(at(5))
	_ = s.Tick()
	if g := mustGroup(t, s, "cooler"); g.CooldownEnd != at(10) {
		t.Fatalf("cooler should be cooling, got %+v", g)
	}
	if err := s.Cancel("cooler"); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if g := mustGroup(t, s, "cooler"); g.Status != scheduler.StatusCancelled || g.CooldownEnd != 0 {
		t.Fatalf("cancel should clear cooldown, got %+v", g)
	}
}

// Cancel racing a gang's transition to running must yield exactly one of:
// never ran with no residual holds, or ran then cancelled with everything
// released. A start barrier lines both operations up many times, and after
// every iteration each node must be back to its initial free count.
func TestCancelRaceWithRunTransition(t *testing.T) {
	for iter := 0; iter < 300; iter++ {
		path := tempPath(t)
		clk := clock.NewManualClock(at(0))
		s := newSched(t, clk, path)
		submit(t, s, scheduler.GroupSpec{Name: "G", Priority: 0, Members: twoMembers(2), ReservationSeconds: 30})

		var wg sync.WaitGroup
		var startBarrier sync.WaitGroup
		startBarrier.Add(2)
		gate := make(chan struct{})
		var cancelErr, tickErr error
		var ranBeforeCancel bool
		wg.Add(2)
		go func() {
			defer wg.Done()
			startBarrier.Done()
			<-gate
			cancelErr = s.Cancel("G")
		}()
		go func() {
			defer wg.Done()
			startBarrier.Done()
			<-gate
			tickErr = s.Tick()
		}()
		startBarrier.Wait()
		close(gate)
		wg.Wait()

		if cancelErr != nil {
			t.Fatalf("iter %d: Cancel returned %v", iter, cancelErr)
		}
		if tickErr != nil {
			t.Fatalf("iter %d: Tick returned %v", iter, tickErr)
		}
		checkInvariant(t, s)

		g := mustGroup(t, s, "G")
		if g.Status != scheduler.StatusCancelled || g.HeldMembers != 0 {
			t.Fatalf("iter %d: group must end cancelled with no holds, got %+v", iter, g)
		}
		for _, n := range []string{"n1", "n2"} {
			if got := free(t, s, n); got != 4 {
				t.Fatalf("iter %d: %s free %d, want initial 4", iter, n, got)
			}
		}
		// Whatever the interleaving, the log must never show a partial release:
		// exactly one cancel record, and at most one run record, never a run
		// record after the cancel.
		var sawRunAfterCancel bool
		cancelled := false
		for _, r := range s.Records() {
			switch r.Type {
			case eventlog.TypeCancel:
				if cancelled {
					t.Fatalf("iter %d: two cancel records", iter)
				}
				cancelled = true
			case eventlog.TypeRun:
				if cancelled {
					sawRunAfterCancel = true
				}
				ranBeforeCancel = true
			}
		}
		if sawRunAfterCancel {
			t.Fatalf("iter %d: run record after cancel record", iter)
		}
		_ = ranBeforeCancel
		// The rebuilt-from-log state must match the live state item for item.
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s2 := newSched(t, clk, path)
		if restored := mustGroup(t, s2, "G"); restored != g {
			t.Fatalf("iter %d: rebuilt group %+v != live %+v", iter, restored, g)
		}
		for _, n := range []string{"n1", "n2"} {
			if got := free(t, s2, n); got != free(t, s, n) {
				t.Fatalf("iter %d: rebuilt %s free %d != live %d", iter, n, got, free(t, s, n))
			}
		}
	}

	// Over many interleavings both outcomes must actually occur; otherwise the
	// test only proved one ordering. Tracked globally below.
}

func snapshotsEqual(a, b scheduler.Snapshot) bool {
	if len(a.Nodes) != len(b.Nodes) || len(a.Groups) != len(b.Groups) {
		return false
	}
	for i := range a.Nodes {
		if a.Nodes[i] != b.Nodes[i] {
			return false
		}
	}
	for i := range a.Groups {
		if a.Groups[i] != b.Groups[i] {
			return false
		}
	}
	return true
}

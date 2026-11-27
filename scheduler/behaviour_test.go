package scheduler_test

import (
	"os"
	"strings"
	"testing"

	"gang-batch-scheduler/clock"
	"gang-batch-scheduler/scheduler"
)

func TestRepeatedTickAtSameInstantIsNoOp(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "A", Members: twoMembers(3), ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	before := len(s.Records())
	snap := s.Snapshot()
	// Two 3-cpu members cannot fit the 4-cpu nodes simultaneously, so A holds
	// one reservation after the first cycle; repeat Ticks must add nothing.
	for i := 0; i < 5; i++ {
		if err := s.Tick(); err != nil {
			t.Fatal(err)
		}
		if len(s.Records()) != before {
			t.Fatalf("tick %d appended %d records", i, len(s.Records())-before)
		}
		if got := s.Snapshot(); !snapshotsEqual(got, snap) {
			t.Fatalf("tick %d changed state:\n before %+v\n after  %+v", i, snap, got)
		}
	}
}

func TestTickAfterMutationAtSameInstantStillPlaces(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "blocker", Priority: 5, Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "A"); g.HeldMembers != 1 {
		t.Fatalf("setup: A should hold one member, got %+v", g)
	}
	// Finish the blocker and re-tick without moving the clock: the freed
	// resource must be usable in the very same instant.
	if err := s.Finish("blocker"); err != nil {
		t.Fatal(err)
	}
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if g := mustGroup(t, s, "A"); g.Status != scheduler.StatusRunning || g.HeldMembers != 2 {
		t.Fatalf("A should complete its gang after the blocker freed the node, got %+v", g)
	}
}

func TestBlockedGroupDoesNotStopLaterGroupsWithStuckHead(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	// Head needs 3 on both nodes and one more member that can never fit, so it
	// stays waiting while holding two members. A later, lower-priority group
	// must still be processed.
	submit(t, s, scheduler.GroupSpec{Name: "head", Priority: 20,
		Members: []scheduler.Member{{CPUs: 3}, {CPUs: 3}, {CPUs: 2}}, ReservationSeconds: 1000})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "head"); g.HeldMembers != 2 || g.Status != scheduler.StatusWaiting {
		t.Fatalf("setup: head should hold 2 members and wait, got %+v", g)
	}
	// Every node now has 1 cpu free; a 1-cpu group must be placed even though
	// head is blocked.
	submit(t, s, scheduler.GroupSpec{Name: "tail", Priority: 0, Members: []scheduler.Member{{CPUs: 1}}, ReservationSeconds: 1000})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s)
	if g := mustGroup(t, s, "tail"); g.Status != scheduler.StatusRunning {
		t.Fatalf("tail must not be blocked by head, got %+v", g)
	}
}

func TestCredentialsNeverLeak(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	const secret = "pull-cred-UNIQUE-XYZZY"
	submit(t, s, scheduler.GroupSpec{Name: "G", Members: twoMembers(2), ReservationSeconds: 30, Credential: secret})
	if cred, ok := s.Credential("G"); !ok || cred != secret {
		t.Fatalf("credential should be available in memory, got %q %v", cred, ok)
	}
	// Trigger every event type.
	submit(t, s, scheduler.GroupSpec{Name: "blocker", Priority: 10, Members: []scheduler.Member{{CPUs: 2}}, ReservationSeconds: 5})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "G"); g.Status != scheduler.StatusRunning {
		t.Fatalf("G should have run in this setup: %+v", g)
	}
	if err := s.Finish("G"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(at(5))
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	submit(t, s, scheduler.GroupSpec{Name: "H", Members: twoMembers(2), ReservationSeconds: 5, Credential: secret})
	_ = s.Tick()
	if err := s.Cancel("H"); err != nil {
		t.Fatal(err)
	}

	// The secret must not appear in any log byte.
	data, err := readFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if contains(data, secret) {
		t.Fatal("credential leaked into the log file")
	}
	if cred, ok := s.Credential("G"); ok && cred != "" {
		t.Fatalf("completed group must have no credential, got %q", cred)
	}
	// Nor in String output.
	for _, r := range s.Records() {
		if contains([]byte(r.Reason+r.Group+r.Node), secret) {
			t.Fatal("credential leaked into a record field")
		}
	}
	gi, _ := s.Group("G")
	if contains([]byte(gi.String()), secret) {
		t.Fatal("credential leaked into GroupInfo.String")
	}
	for _, n := range s.Snapshot().Nodes {
		if contains([]byte(n.String()), secret) {
			t.Fatal("credential leaked into NodeInfo.String")
		}
	}
	// A group that is still live across the restart, holding one of two 4-cpu
	// members so it stays in the waiting state.
	submit(t, s, scheduler.GroupSpec{Name: "W", Members: twoMembers(4), ReservationSeconds: 30, Credential: secret})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	if g := mustGroup(t, s, "W"); g.HeldMembers != 1 {
		t.Fatalf("W should hold one member: %+v", g)
	}
	// After restart, credentials are empty and must be rebound by name.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := newSched(t, clk, path)
	if cred, ok := s2.Credential("W"); !ok || cred != "" {
		t.Fatalf("after restart credential must be empty, got %q %v", cred, ok)
	}
	if err := s2.BindCredential("W", "rebound"); err != nil {
		t.Fatal(err)
	}
	if cred, _ := s2.Credential("W"); cred != "rebound" {
		t.Fatalf("rebind failed, got %q", cred)
	}
}

func TestEveryFailurePathMatchesRebuild(t *testing.T) {
	path := tempPath(t)
	clk := clock.NewManualClock(at(0))
	s := newSched(t, clk, path)
	submit(t, s, scheduler.GroupSpec{Name: "R", Priority: 10, Members: []scheduler.Member{{CPUs: 3}}, ReservationSeconds: 1000})
	submit(t, s, scheduler.GroupSpec{Name: "A", Priority: 0, Members: twoMembers(3), ReservationSeconds: 30})
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(at(8))
	if err := s.Tick(); err != nil {
		t.Fatal(err)
	}
	// Deliberately failing operations.
	_ = s.Finish("A")                                                                                             // waiting
	_ = s.Cancel("missing")                                                                                       // unknown
	_ = s.Submit(scheduler.GroupSpec{Name: "A", Members: twoMembers(1), ReservationSeconds: 1})                   // duplicate
	_ = s.Submit(scheduler.GroupSpec{Name: "big", Members: []scheduler.Member{{CPUs: 9}}, ReservationSeconds: 1}) // oversized

	checkInvariant(t, s)
	live := s.Snapshot()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := newSched(t, clk, path)
	rebuilt := s2.Snapshot()
	if !snapshotsEqual(live, rebuilt) {
		t.Fatalf("rebuilt state differs after failure paths:\n live %+v\n rebuilt %+v", live, rebuilt)
	}
	if err := s2.Tick(); err != nil {
		t.Fatal(err)
	}
	checkInvariant(t, s2)
}

func readFile(path string) ([]byte, error) {
	return os.ReadFile(path)
}

func contains(haystack []byte, needle string) bool {
	return strings.Contains(string(haystack), needle)
}

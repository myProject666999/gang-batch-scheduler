package clock_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"gang-batch-scheduler/clock"
)

func TestManualClockAdvances(t *testing.T) {
	c := clock.NewManualClock(100)
	if got := c.Now(); got != 100 {
		t.Fatalf("Now = %d", got)
	}
	c.Advance(50)
	if got := c.Now(); got != 150 {
		t.Fatalf("Now = %d", got)
	}
	c.Advance(-10) // ignored
	if got := c.Now(); got != 150 {
		t.Fatalf("negative advance changed time: %d", got)
	}
}

func TestManualClockWaitAlreadyDue(t *testing.T) {
	c := clock.NewManualClock(100)
	if ok := c.Wait(50, nil); !ok {
		t.Fatal("wait for a past deadline must return true")
	}
	if ok := c.Wait(100, nil); !ok {
		t.Fatal("wait for the current time must return true")
	}
}

func TestManualClockWaitWakesOnAdvance(t *testing.T) {
	c := clock.NewManualClock(0)
	var woke atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		woke.Store(c.Wait(1000, nil))
	}()
	// Either Wait registers first (and is woken by Advance) or Advance lands
	// first (and Wait observes a due deadline); both are true outcomes.
	c.Advance(1000)
	wg.Wait()
	if !woke.Load() {
		t.Fatal("waiter was not woken by Advance")
	}
}

func TestManualClockWaitStop(t *testing.T) {
	c := clock.NewManualClock(0)
	stop := make(chan struct{})
	var woke atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		woke.Store(c.Wait(1000, stop))
	}()
	close(stop)
	wg.Wait()
	if woke.Load() {
		t.Fatal("wait with a closed stop channel must report false")
	}
}

func TestManualClockCloseUnblocksWaiters(t *testing.T) {
	c := clock.NewManualClock(0)
	var woke atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		woke.Store(c.Wait(1000, make(chan struct{})))
	}()
	c.Close()
	c.Close() // idempotent
	wg.Wait()
	if woke.Load() {
		t.Fatal("closed clock must report false")
	}
}

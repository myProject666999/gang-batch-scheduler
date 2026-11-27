// Package clock provides the injectable time source used by the scheduler.
//
// The scheduler never reads the wall clock itself, never sleeps, and never
// starts a background timer. Every timestamp and every deadline is derived
// from the Clock it is constructed with, which makes the whole schedule
// reproducible in tests that advance time by hand.
package clock

import (
	"sync"
	"time"
)

// Clock is the only time source the scheduler is allowed to use.
// Now returns the current time in Unix nanoseconds.
// Wait blocks the calling goroutine until the clock reaches t, returning
// false if the wait was interrupted by Close or by a stop signal.
type Clock interface {
	Now() int64
	Wait(t int64, stop <-chan struct{}) bool
}

// RealClock reads the operating system clock. It is only a convenience for
// programs that wire the scheduler into a production loop; the scheduler and
// its tests never depend on it.
type RealClock struct{}

// Now returns the current wall-clock time in Unix nanoseconds.
func (RealClock) Now() int64 { return time.Now().UnixNano() }

// Wait sleeps until t or until stop is closed, whichever comes first.
func (RealClock) Wait(t int64, stop <-chan struct{}) bool {
	for {
		left := time.Until(time.Unix(0, t))
		if left <= 0 {
			return true
		}
		select {
		case <-stop:
			return false
		case <-time.After(left):
			return true
		}
	}
}

// ManualClock is a clock whose time only moves when a test advances it.
// It is fully safe for concurrent use so tests can run it alongside the
// scheduler under the race detector.
type ManualClock struct {
	mu    sync.Mutex
	now   int64
	wait  map[int64]chan struct{} // keyed by deadline
	close chan struct{}
}

// NewManualClock returns a ManualClock parked at start. Test clocks are
// normally created with a small positive value so that zero never doubles as
// "unset" for a submit timestamp.
func NewManualClock(start int64) *ManualClock {
	return &ManualClock{
		now:   start,
		wait:  make(map[int64]chan struct{}),
		close: make(chan struct{}),
	}
}

// Now returns the current manual time in Unix nanoseconds.
func (c *ManualClock) Now() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d and wakes every waiter whose deadline
// has been reached. Advancing by a negative amount is a no-op.
func (c *ManualClock) Advance(d int64) {
	if d < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now += d
	for t, ch := range c.wait {
		if t <= c.now {
			close(ch)
			delete(c.wait, t)
		}
	}
}

// Wait blocks until the clock is at or past t, or until stop is closed, or
// until the clock itself is closed. It returns true only if the deadline was
// actually reached.
func (c *ManualClock) Wait(t int64, stop <-chan struct{}) bool {
	c.mu.Lock()
	if c.now >= t {
		c.mu.Unlock()
		return true
	}
	ch, ok := c.wait[t]
	if !ok {
		ch = make(chan struct{})
		c.wait[t] = ch
	}
	closing := c.close
	c.mu.Unlock()

	select {
	case <-ch:
		return true
	case <-stop:
		return false
	case <-closing:
		return false
	}
}

// Close unblocks all current and future waiters. It is safe to call twice.
func (c *ManualClock) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.close:
	default:
		close(c.close)
	}
	for t, ch := range c.wait {
		close(ch)
		delete(c.wait, t)
	}
}

// Package fakeclock provides a manually advanced stream.Clock for tests of
// the batch-mode wait: no test needs to sleep for a real maxWaitMs.
package fakeclock

import (
	"sync"
	"time"

	"github.com/openflange/openflange-go/stream"
)

// Clock is a stream.Clock whose time only moves when Advance is called.
type Clock struct {
	mu      sync.Mutex
	now     time.Time
	timers  map[*timer]struct{}
	created int
	changed chan struct{} // closed and replaced whenever a timer is created
}

// New returns a clock at an arbitrary fixed instant.
func New() *Clock {
	return &Clock{now: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC), timers: map[*timer]struct{}{}, changed: make(chan struct{})}
}

type timer struct {
	c    *Clock
	at   time.Time
	ch   chan time.Time
	done bool
}

func (t *timer) C() <-chan time.Time { return t.ch }

func (t *timer) Stop() {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	delete(t.c.timers, t)
}

// Now implements stream.Clock.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer implements stream.Clock.
func (c *Clock) NewTimer(d time.Duration) stream.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &timer{c: c, at: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers[t] = struct{}{}
	c.created++
	close(c.changed)
	c.changed = make(chan struct{})
	if d <= 0 {
		t.fire(c.now)
	}
	return t
}

func (t *timer) fire(now time.Time) {
	if !t.done {
		t.done = true
		t.ch <- now
	}
}

// Advance moves the clock forward and fires every timer that is due.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for t := range c.timers {
		if !t.at.After(c.now) {
			t.fire(c.now)
		}
	}
}

// Active returns the number of timers that were created and not stopped.
func (c *Clock) Active() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// Created returns the number of timers created so far.
func (c *Clock) Created() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.created
}

// AwaitTimers blocks until at least n timers have been created in total, or
// the timeout expires; it reports whether the count was reached. It lets a
// test wait for "the reader is now waiting on its timer" without sleeping.
func (c *Clock) AwaitTimers(n int, timeout time.Duration) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		if c.created >= n {
			c.mu.Unlock()
			return true
		}
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
		case <-deadline.C:
			return false
		}
	}
}

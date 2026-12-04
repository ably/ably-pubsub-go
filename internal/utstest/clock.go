package utstest

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Epoch is the time a Clock starts at unless told otherwise:
// 2024-01-01T00:00:00Z, the time the UTS specs use for their server_time_ms
// fixture (1704067200000).
var Epoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// Clock is the UTS fake clock, behind enable_fake_timers() and
// ADVANCE_TIME(ms). Time moves only when a test calls Advance or Set, so
// timeouts, retries and backoff run without real delays.
//
// Its Now and After methods have the shapes of the SDK's time seam, so a test
// installs it into a client in place of real time. A mock transport must use the
// same clock, because the SDK derives its read deadline from Now but the waiting
// happens inside the transport.
//
// # Advancing does not wait for the SDK
//
// This is where a Go fake clock differs from the JavaScript one the UTS
// pseudocode is written against. In JavaScript, advancing the clock runs timer
// callbacks on the test's own event loop, so the SDK's reaction is complete when
// the advance returns. In Go the SDK runs on its own goroutines, so Advance
// guarantees only that due timers have been delivered.
//
// So never assert immediately after Advance. Wait, with a bound, for an effect a
// caller can observe, such as a state change, a protocol message or an HTTP
// request reaching a mock. This is what the specs' process_pending_events()
// maps to in Go.
//
// In the other direction, an Advance made before the SDK has armed the timer it
// was meant to fire does nothing, and the timer is then armed relative to the
// new time. Wait for the timer to be armed first, by name, with WaitForTimer.
type Clock struct {
	mtx    sync.Mutex
	now    time.Time
	nextID int
	timers map[int]*fakeTimer
	// changed is closed and replaced whenever timers changes, to wake waiters.
	changed chan struct{}
}

// fakeTimer is a timer that has been armed and has not yet fired or been
// cancelled.
type fakeTimer struct {
	label string
	due   time.Time
	// out receives the due time when the timer fires, or is closed if the
	// timer is cancelled. It has room for one value, so firing never blocks.
	out chan time.Time
	// done is closed when the timer fires or is cancelled.
	done chan struct{}
}

// NewClock returns a Clock stopped at Epoch.
func NewClock() *Clock { return NewClockAt(Epoch) }

// NewClockAt returns a Clock stopped at t.
func NewClockAt(t time.Time) *Clock {
	return &Clock{
		now:     t,
		timers:  map[int]*fakeTimer{},
		changed: make(chan struct{}),
	}
}

// Now reports the current fake time.
func (c *Clock) Now() time.Time {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.now
}

// After returns a channel that receives the fake time once d has elapsed on
// this clock. If ctx is done first, the channel is closed without a value. This
// is the contract of the SDK's After seam.
//
// label names the timer, so that WaitForTimer can find it. The timer is
// registered before After returns.
func (c *Clock) After(ctx context.Context, d time.Duration, label string) <-chan time.Time {
	timer := &fakeTimer{
		label: label,
		out:   make(chan time.Time, 1),
		done:  make(chan struct{}),
	}

	c.mtx.Lock()
	timer.due = c.now.Add(d)
	if d <= 0 {
		c.mtx.Unlock()
		timer.out <- timer.due
		close(timer.done)
		return timer.out
	}
	id := c.nextID
	c.nextID++
	c.timers[id] = timer
	c.broadcastLocked()
	c.mtx.Unlock()

	go func() {
		select {
		case <-ctx.Done():
			c.cancel(id)
		case <-timer.done:
		}
	}()

	return timer.out
}

// cancel closes the timer's channel without a value, unless it has already
// fired.
func (c *Clock) cancel(id int) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	timer, ok := c.timers[id]
	if !ok {
		return
	}
	delete(c.timers, id)
	close(timer.out)
	close(timer.done)
	c.broadcastLocked()
}

func (c *Clock) broadcastLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// Advance moves the clock forward by d, firing every timer that falls due, in
// order of due time. Each timer receives its own due time rather than the time
// advanced to, so one large Advance fires timers the same way as several small
// ones.
//
// Advance delivers the timers. It does not wait for the SDK to react to them.
func (c *Clock) Advance(d time.Duration) {
	if d < 0 {
		panic("utstest: Clock.Advance called with a negative duration")
	}

	c.mtx.Lock()
	defer c.mtx.Unlock()

	target := c.now.Add(d)
	for {
		id, timer := c.earliestLocked()
		if timer == nil || timer.due.After(target) {
			break
		}
		c.now = timer.due
		delete(c.timers, id)
		timer.out <- timer.due
		close(timer.done)
		c.broadcastLocked()
	}
	c.now = target
}

// earliestLocked returns the armed timer that is due first, or nil if none is
// armed. Timers due at the same time are ordered by when they were armed.
func (c *Clock) earliestLocked() (int, *fakeTimer) {
	var (
		earliestID int
		earliest   *fakeTimer
	)
	for id, timer := range c.timers {
		if earliest == nil || timer.due.Before(earliest.due) ||
			(timer.due.Equal(earliest.due) && id < earliestID) {
			earliestID, earliest = id, timer
		}
	}
	return earliestID, earliest
}

// Set moves the clock to t, firing any timers that fall due. It panics if t is
// before the current time, because a fake clock must not run backwards.
func (c *Clock) Set(t time.Time) {
	now := c.Now()
	if t.Before(now) {
		panic("utstest: Clock.Set called with a time before the current time")
	}
	c.Advance(t.Sub(now))
}

// WaitForTimer blocks until a timer with the given label is armed. A test
// calls it before Advance, so that the advance fires the timer it means:
//
//	if err := clock.WaitForTimer(ctx, ably.TimerConnectionRetry); err != nil {
//		t.Fatal(err)
//	}
//	clock.Advance(retryTimeout)
//
// A label is not unique, because several channels may each arm a retry timer.
// WaitForTimer reports whether at least one is armed, so a test about a
// particular one should also assert on its effect.
//
// If ctx carries no deadline, DefaultWaitTimeout applies.
func (c *Clock) WaitForTimer(ctx context.Context, label string) error {
	return c.waitFor(ctx, fmt.Sprintf("the %s timer to be armed", label), func(timer *fakeTimer) bool {
		return timer.label == label
	})
}

// WaitForTimerDue blocks until a timer with the given label is armed to fire at
// or after due.
//
// Where WaitForTimer reports whether a timer is armed, this reports whether it
// has moved, which is what a test about a timer being reset needs. It is also
// not satisfied by a timer that has just been cancelled but not yet removed,
// which WaitForTimer can be.
//
// If ctx carries no deadline, DefaultWaitTimeout applies.
func (c *Clock) WaitForTimerDue(ctx context.Context, label string, due time.Time) error {
	what := fmt.Sprintf("the %s timer to be armed for %v or later", label, due)
	return c.waitFor(ctx, what, func(timer *fakeTimer) bool {
		return timer.label == label && !timer.due.Before(due)
	})
}

func (c *Clock) waitFor(ctx context.Context, what string, match func(*fakeTimer) bool) error {
	ctx, cancel := WithDefaultTimeout(ctx)
	defer cancel()

	for {
		c.mtx.Lock()
		for _, timer := range c.timers {
			if match(timer) {
				c.mtx.Unlock()
				return nil
			}
		}
		changed := c.changed
		c.mtx.Unlock()

		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("%w (armed: %s)", WaitError(ctx, what), c.armed())
		}
	}
}

// armed lists the timers currently armed, for a failure message. A test
// waiting on the wrong name is the likeliest reason to see one.
func (c *Clock) armed() string {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	if len(c.timers) == 0 {
		return "none"
	}
	timers := make([]string, 0, len(c.timers))
	for _, timer := range c.timers {
		timers = append(timers, fmt.Sprintf("%s in %v", timer.label, timer.due.Sub(c.now)))
	}
	sort.Strings(timers)
	return strings.Join(timers, ", ")
}

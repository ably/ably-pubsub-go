//go:build !integration
// +build !integration

package utstest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClock_DoesNotMoveOnItsOwn(t *testing.T) {
	clock := NewClock()

	assert.Equal(t, Epoch, clock.Now())
	time.Sleep(10 * time.Millisecond)
	assert.Equal(t, Epoch, clock.Now(), "fake time must only move via Advance")

	clock.Advance(time.Minute)
	assert.Equal(t, Epoch.Add(time.Minute), clock.Now())
}

func TestClock_AfterFiresOnlyWhenDue(t *testing.T) {
	clock := NewClock()

	ch := clock.After(context.Background(), time.Minute, "test")

	clock.Advance(59 * time.Second)
	select {
	case <-ch:
		t.Fatal("timer fired before its deadline")
	default:
	}

	clock.Advance(time.Second)
	select {
	case fired := <-ch:
		assert.Equal(t, Epoch.Add(time.Minute), fired,
			"a timer must report its own deadline, not the time advanced to")
	case <-time.After(time.Second):
		t.Fatal("timer did not fire once due")
	}
}

// A single Advance spanning several deadlines fires all of them, each
// reporting its own deadline rather than the time advanced to.
//
// Note this cannot assert the order the *receivers* observe: the sends happen
// in deadline order, but goroutines woken by them are scheduled arbitrarily.
// Per-timer deadline correctness is the observable property.
func TestClock_AdvanceFiresAllDueTimers(t *testing.T) {
	clock := NewClock()

	durations := []time.Duration{3 * time.Second, time.Second, 2 * time.Second}
	chans := make([]<-chan time.Time, len(durations))
	labels := make([]string, len(durations))
	for i, d := range durations {
		labels[i] = fmt.Sprintf("test.%d", i)
		chans[i] = clock.After(context.Background(), d, labels[i])
	}

	for _, label := range labels {
		require.NoError(t, clock.WaitForTimer(context.Background(), label))
	}
	clock.Advance(5 * time.Second)

	for i, ch := range chans {
		select {
		case fired := <-ch:
			assert.Equal(t, Epoch.Add(durations[i]), fired,
				"timer %v reported the wrong deadline", durations[i])
		case <-time.After(time.Second):
			t.Fatalf("timer %v did not fire", durations[i])
		}
	}

	assert.Equal(t, Epoch.Add(5*time.Second), clock.Now())
}

func TestClock_SameDeadlineTimersBothFire(t *testing.T) {
	clock := NewClock()

	first := clock.After(context.Background(), time.Second, "test")
	second := clock.After(context.Background(), time.Second, "test")

	clock.Advance(time.Second)

	for _, ch := range []<-chan time.Time{first, second} {
		select {
		case fired := <-ch:
			assert.Equal(t, Epoch.Add(time.Second), fired)
		case <-time.After(time.Second):
			t.Fatal("a same-deadline timer did not fire")
		}
	}
}

// Cancelling the context must close the channel without a value, matching
// ablyutil.After, which is the contract the SDK's internal timer seam relies on.
func TestClock_AfterClosesOnContextCancel(t *testing.T) {
	clock := NewClock()

	ctx, cancel := context.WithCancel(context.Background())
	ch := clock.After(ctx, time.Minute, "test")
	require.NoError(t, clock.WaitForTimer(context.Background(), "test"))

	cancel()

	select {
	case fired, ok := <-ch:
		assert.False(t, ok, "cancelled timer must close its channel, got %v", fired)
	case <-time.After(time.Second):
		t.Fatal("cancelled timer did not close its channel")
	}

	// A cancelled timer must be deregistered, so advancing past its deadline
	// delivers nothing.
	clock.Advance(time.Hour)
	select {
	case _, ok := <-ch:
		assert.False(t, ok, "a cancelled timer must not fire later")
	default:
	}
}

func TestClock_WaitForTimer(t *testing.T) {
	t.Run("returns once the named timer is armed", func(t *testing.T) {
		clock := NewClock()

		fired := make(chan time.Time, 1)
		go func() {
			// Another timer first, which the wait must not be satisfied by.
			clock.After(context.Background(), time.Hour, otherTimer)
			fired <- <-clock.After(context.Background(), time.Second, retryTimer)
		}()

		require.NoError(t, clock.WaitForTimer(context.Background(), retryTimer))
		clock.Advance(time.Second)

		select {
		case <-fired:
		case <-time.After(time.Second):
			t.Fatal("the timer did not fire, so it did not exist when the wait returned")
		}
	})

	t.Run("is not satisfied by a different timer", func(t *testing.T) {
		clock := NewClock()
		clock.After(context.Background(), time.Second, otherTimer)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		err := clock.WaitForTimer(ctx, retryTimer)
		require.ErrorIs(t, err, ErrWaitTimeout)
		// The message lists what *is* armed, since waiting on the wrong name is
		// the likeliest reason to be reading it.
		assert.Contains(t, err.Error(), retryTimer)
		assert.Contains(t, err.Error(), otherTimer)
	})

	t.Run("is not satisfied by a timer that has already fired", func(t *testing.T) {
		clock := NewClock()

		out := clock.After(context.Background(), time.Second-time.Millisecond, retryTimer)
		clock.Advance(time.Second)
		<-out

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		assert.ErrorIs(t, clock.WaitForTimer(ctx, retryTimer), ErrWaitTimeout)
	})

	t.Run("is not satisfied by a cancelled timer", func(t *testing.T) {
		clock := NewClock()

		ctx, cancel := context.WithCancel(context.Background())
		out := clock.After(ctx, time.Second, retryTimer)
		cancel()
		<-out // closed, not sent: the timer is gone.

		waitCtx, waitCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer waitCancel()

		assert.ErrorIs(t, clock.WaitForTimer(waitCtx, retryTimer), ErrWaitTimeout)
	})
}

func TestClock_WaitForTimerDue(t *testing.T) {
	t.Run("returns once the timer is armed for the due time or later", func(t *testing.T) {
		clock := NewClock()
		clock.After(context.Background(), 2*time.Second, retryTimer)

		require.NoError(t, clock.WaitForTimerDue(context.Background(), retryTimer, Epoch.Add(time.Second)))
		require.NoError(t, clock.WaitForTimerDue(context.Background(), retryTimer, Epoch.Add(2*time.Second)))
	})

	t.Run("is not satisfied by a timer due earlier", func(t *testing.T) {
		clock := NewClock()
		clock.After(context.Background(), time.Second, retryTimer)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		assert.ErrorIs(t, clock.WaitForTimerDue(ctx, retryTimer, Epoch.Add(2*time.Second)), ErrWaitTimeout)
	})

	t.Run("sees a timer re-armed later", func(t *testing.T) {
		clock := NewClock()

		ctx, cancel := context.WithCancel(context.Background())
		clock.After(ctx, time.Second, retryTimer)
		go func() {
			cancel()
			clock.After(context.Background(), 3*time.Second, retryTimer)
		}()

		require.NoError(t, clock.WaitForTimerDue(context.Background(), retryTimer, Epoch.Add(3*time.Second)))
	})
}

func TestClock_SetPanicsGoingBackwards(t *testing.T) {
	clock := NewClock()
	clock.Advance(time.Hour)

	assert.Panics(t, func() { clock.Set(Epoch) })

	clock.Set(Epoch.Add(2 * time.Hour))
	assert.Equal(t, Epoch.Add(2*time.Hour), clock.Now())
}

// Exercises the adapter's lock discipline: registration, cancellation and
// advancing all racing each other must not deadlock, race, or lose a timer.
//
// Advancing concurrently with registration means a timer may be registered
// after the clock has already passed its deadline, so liveness is guaranteed
// by a final flush once every registration is done, rather than by the racing
// advances.
func TestClock_ConcurrentUse(t *testing.T) {
	const timers = 50

	clock := NewClock()
	results := make(chan (<-chan time.Time), timers)

	var registered sync.WaitGroup
	for i := 0; i < timers; i++ {
		i := i
		registered.Add(1)
		go func() {
			defer registered.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			ch := clock.After(ctx, time.Duration(i%10+1)*time.Second, "test")
			if i%3 == 0 {
				cancel() // closes ch without a value
			}
			results <- ch
		}()
	}

	advancing := make(chan struct{})
	var advancer sync.WaitGroup
	advancer.Add(1)
	go func() {
		defer advancer.Done()
		for {
			select {
			case <-advancing:
				return
			default:
				clock.Advance(100 * time.Millisecond)
			}
		}
	}()

	registered.Wait()
	close(advancing)
	advancer.Wait()

	// Every timer now exists, so one large advance must resolve them all.
	clock.Advance(time.Hour)

	for i := 0; i < timers; i++ {
		ch := <-results
		select {
		case <-ch: // fired, or closed by cancellation; both are resolutions
		case <-time.After(2 * time.Second):
			t.Fatal("timer neither fired nor was cancelled")
		}
	}
}

// Timer labels for these tests. The clock treats a label as an opaque name.
const (
	retryTimer = "connection.retry"
	otherTimer = "transport.readDeadline"
)

package utstest

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// DefaultWaitTimeout bounds the harness's waits when the context they are given
// carries no deadline of its own. Without it, a test waiting for something that
// never happens would hang until the whole go test run times out, and lose the
// point of failure.
//
// It is real time, not fake. It is the backstop for a test that will never make
// progress, so it has to elapse whether or not the fake clock moves.
const DefaultWaitTimeout = 10 * time.Second

// ErrWaitTimeout is returned when a wait gives up because its deadline passed.
var ErrWaitTimeout = errors.New("utstest: timed out")

// WithDefaultTimeout bounds ctx by DefaultWaitTimeout unless it already carries
// a deadline.
func WithDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, DefaultWaitTimeout)
}

// WaitError returns the error for a wait on what that ended because ctx did. It
// wraps ErrWaitTimeout if the deadline passed, and ctx's error otherwise.
func WaitError(ctx context.Context, what string) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w waiting for %s", ErrWaitTimeout, what)
	}
	return fmt.Errorf("utstest: context done waiting for %s: %w", what, ctx.Err())
}

package ably

import (
	"context"
	"time"
)

// The library's timers. Every timer the library arms through clientOptions.after
// is named by one of these.
//
// Real time ignores the name. A fake clock records it, so that a test can wait
// for a particular timer to be armed before advancing time. An advance that
// arrives before the timer exists does nothing, and the timer is then armed
// relative to the new time and never fires.
const (
	// timerConnectionRetry is the wait before retrying a connection attempt,
	// disconnectedRetryTimeout or suspendedRetryTimeout depending on the state
	// being retried from (RTN14d, RTN14f).
	timerConnectionRetry = "connection.retry"

	// timerConnectionStateTTL is the deadline after which a connection that
	// has been DISCONNECTED throughout becomes SUSPENDED (RTN14e).
	timerConnectionStateTTL = "connection.stateTTL"

	// timerChannelRetry is the wait before reattaching a SUSPENDED channel
	// (RTL13b).
	timerChannelRetry = "channel.retry"

	// timerChannelAttach and timerChannelDetach bound how long an ATTACH or
	// DETACH may go unanswered (RTL4f, RTL5f).
	timerChannelAttach = "channel.attach"
	timerChannelDetach = "channel.detach"

	// timerReadDeadline is the transport's read deadline. The transport arms
	// it rather than the library, so a mock transport uses this name for it.
	timerReadDeadline = "transport.readDeadline"
)

// after returns a channel that receives once d has elapsed, or that is closed
// without a value if ctx is cancelled first. label names the timer, and must be
// one of the constants above.
func (o *clientOptions) after(ctx context.Context, d time.Duration, label string) <-chan time.Time {
	if o.labelledAfter != nil {
		return o.labelledAfter(ctx, d, label)
	}
	return o.After(ctx, d)
}

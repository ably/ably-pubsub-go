//go:build !integration
// +build !integration

// Helpers for UTS-derived realtime tests: building a client on the mock
// transport and fake clock, and the state assertions the pseudocode's
// AWAIT_STATE and CONTAINS_IN_ORDER map onto.

package ably_test

import (
	"context"
	"testing"
	"time"

	"github.com/ably/ably-pubsub-go/v2/internal/ably"
	"github.com/ably/ably-pubsub-go/v2/internal/utstest"
)

// utsKey is a well-formed API key. Unit tests never reach Ably, so nothing
// checks it.
const utsKey = "appId.keyId:keySecret"

// utsRealtimeOptions returns the options for a client on mock and clock. The
// mock must be on the same clock, so that read deadlines are on fake time.
//
// Fallback hosts are off. Behind one mock every host is the same mock, so a
// failure that qualifies for a fallback would make five more identical attempts,
// changing the attempt counts a test asserts on. Specs about fallbacks build
// their clients themselves.
func utsRealtimeOptions(clock *utstest.Clock, mock *MockWebSocket, extra ...ably.ClientOption) []ably.ClientOption {
	opts := []ably.ClientOption{
		ably.WithKey(utsKey),
		ably.WithClock(clock),
		ably.WithDial(mock.Dial()),
		ably.WithFallbackHosts([]string{}),
	}
	return append(opts, extra...)
}

// connectionStates records a connection's state changes from when it is
// created. Recording into a Stream drops nothing, so a state the connection
// passes through quickly, such as DISCONNECTED before an immediate reconnect,
// is still there to assert on.
type connectionStates struct {
	conn    *ably.Connection
	changes *utstest.Stream[ably.ConnectionStateChange]
	cursor  *utstest.Cursor[ably.ConnectionStateChange]
	off     func()
}

// recordConnectionStates starts recording conn's state changes. Call stop when
// done.
func recordConnectionStates(conn *ably.Connection) *connectionStates {
	changes := utstest.NewStream[ably.ConnectionStateChange]()
	off := conn.OnAll(func(change ably.ConnectionStateChange) {
		changes.Append(change)
	})
	return &connectionStates{
		conn:    conn,
		changes: changes,
		cursor:  changes.Replay(),
		off:     off,
	}
}

// States returns the state of every change recorded so far, in order.
func (r *connectionStates) States() []ably.ConnectionState {
	var states []ably.ConnectionState
	for _, change := range r.changes.All() {
		states = append(states, change.Current)
	}
	return states
}

// WaitFor blocks until a change to want is recorded that this method has not
// already returned, and returns it. It fails the test if that does not happen
// within timeout.
func (r *connectionStates) WaitFor(t *testing.T, want ably.ConnectionState, timeout time.Duration) ably.ConnectionStateChange {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	change, err := r.cursor.NextMatching(ctx, "the connection to become "+want.String(), func(c ably.ConnectionStateChange) bool {
		return c.Current == want
	})
	if err != nil {
		t.Fatalf("%v (state is %v, changes: %v)", err, r.conn.State(), r.States())
	}
	return change
}

func (r *connectionStates) stop() { r.off() }

// waitForConnectionState is AWAIT_STATE for a connection. It returns once conn
// is in state want, and fails the test if that does not happen within timeout.
func waitForConnectionState(t *testing.T, conn *ably.Connection, want ably.ConnectionState, timeout time.Duration) {
	t.Helper()

	// Recording starts before the state is read, so a change between the two
	// is not missed.
	states := recordConnectionStates(conn)
	defer states.stop()

	if conn.State() == want {
		return
	}
	states.WaitFor(t, want, timeout)
}

// containsInOrder reports whether want is a subsequence of got. It is the
// pseudocode's CONTAINS_IN_ORDER.
func containsInOrder(got, want []ably.ConnectionState) bool {
	i := 0
	for _, g := range got {
		if i < len(want) && g == want[i] {
			i++
		}
	}
	return i == len(want)
}

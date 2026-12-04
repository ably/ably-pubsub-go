//go:build !integration
// +build !integration

// Derived from the UTS spec uts/realtime/unit/connection/auto_connect_test.md
// (RTN3).

package ably_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ably/ably-pubsub-go/v2/internal/ably"
	"github.com/ably/ably-pubsub-go/v2/internal/utstest"
)

// UTS: realtime/unit/RTN3/auto-connect-true-0
func TestUTS_RTN3_AutoConnectTrueInitiatesConnectionImmediately(t *testing.T) {
	clock := utstest.NewClock()

	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			conn := c.RespondWithSuccess()
			conn.SendToClient(buildConnected("connection-id", "connection-key"))
		},
		AnswerClose: true,
	})

	// autoConnect defaults to true, so Connect is not called.
	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock)...)
	require.NoError(t, err)
	defer client.Close()

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)

	assert.Equal(t, ably.ConnectionStateConnected, client.Connection.State())
	assert.Equal(t, "connection-id", client.Connection.ID())
}

// UTS: realtime/unit/RTN3/auto-connect-false-1
func TestUTS_RTN3_AutoConnectFalseDoesNotInitiateConnection(t *testing.T) {
	clock := utstest.NewClock()

	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			conn := c.RespondWithSuccess()
			conn.SendToClient(buildConnected("connection-id", "connection-key"))
		},
		AnswerClose: true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock,
		ably.WithAutoConnect(false),
	)...)
	require.NoError(t, err)
	defer client.Close()

	// The spec waits 500ms in real time. Nothing happening has no event to
	// wait for.
	time.Sleep(500 * time.Millisecond)

	assert.Empty(t, mock.ConnectionAttempts(), "no connection should be attempted")
	assert.Equal(t, ably.ConnectionStateInitialized, client.Connection.State())
}

// UTS: realtime/unit/RTN3/explicit-connect-after-false-2
func TestUTS_RTN3_ExplicitConnectAfterAutoConnectFalse(t *testing.T) {
	clock := utstest.NewClock()

	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			conn := c.RespondWithSuccess()
			conn.SendToClient(buildConnected("connection-id", "connection-key"))
		},
		AnswerClose: true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock,
		ably.WithAutoConnect(false),
	)...)
	require.NoError(t, err)
	defer client.Close()

	require.Equal(t, ably.ConnectionStateInitialized, client.Connection.State())
	require.Empty(t, mock.ConnectionAttempts())

	client.Connection.Connect()

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)

	assert.NotEmpty(t, mock.ConnectionAttempts(), "Connect should attempt a connection")
	assert.Equal(t, ably.ConnectionStateConnected, client.Connection.State())
}

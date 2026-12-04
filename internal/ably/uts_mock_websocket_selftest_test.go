//go:build !integration
// +build !integration

// Tests of the mock WebSocket itself. They are not derived from a UTS spec. A
// mock that is wrong without anyone noticing would undermine every realtime
// test built on it.

package ably_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ably/ably-pubsub-go/v2/internal/ably"
	"github.com/ably/ably-pubsub-go/v2/internal/utstest"
)

const utsConnectTimeout = 5 * time.Second

func TestMockWebSocket_ConnectionRefused(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: (*WSPendingConnection).RespondWithRefused,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock, ably.WithAutoConnect(false))...)
	require.NoError(t, err)
	defer client.Close()

	states := recordConnectionStates(client.Connection)
	defer states.stop()

	client.Connection.Connect()

	states.WaitFor(t, ably.ConnectionStateDisconnected, utsConnectTimeout)
	assert.Len(t, mock.EventsOfType(EventConnectionFailure), 1)
	assert.NotContains(t, states.States(), ably.ConnectionStateConnected)
}

func TestMockWebSocket_TransportFailureCausesRedial(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			c.RespondWithSuccess(buildConnected("", ""))
		},
		AnswerClose: true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock)...)
	require.NoError(t, err)
	defer client.Close()

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)
	_, err = mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)

	mock.ActiveConnection().SimulateDisconnect(nil)

	// A connected client that loses its transport reconnects at once (RTN15a),
	// so this needs no clock advance.
	_, err = mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)
	assert.Len(t, mock.EventsOfType(EventServerDisconnect), 1)
}

func TestMockWebSocket_RecordsClientMessagesAndClose(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			c.RespondWithSuccess(buildConnected("", ""))
		},
		AnswerClose: true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock)...)
	require.NoError(t, err)

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)
	client.Close()
	waitForConnectionState(t, client.Connection, ably.ConnectionStateClosed, utsConnectTimeout)

	sent, err := mock.WaitForMessageFromClient(context.Background())
	require.NoError(t, err)
	assert.Equal(t, ably.ActionClose, sent.Action)

	_, err = mock.WaitForClientClose(context.Background())
	assert.NoError(t, err)
}

// mock_websocket.md warns that the wait for the next connection attempt must be
// set up before responding to the current one, or the retry is missed. This
// test responds first and waits afterwards, and still sees the retry.
func TestMockWebSocket_WaitingAfterRespondingSeesTheRetry(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{AnswerClose: true})

	const retryTimeout = time.Second
	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock,
		ably.WithAutoConnect(false),
		ably.WithDisconnectedRetryTimeout(retryTimeout),
	)...)
	require.NoError(t, err)
	defer client.Close()

	client.Connection.Connect()

	first, err := mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)
	first.RespondWithRefused()

	require.NoError(t, clock.WaitForTimer(context.Background(), ably.TimerConnectionRetry))
	clock.Advance(retryTimeout)

	second, err := mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)
	require.NotSame(t, first, second)
	second.RespondWithSuccess(buildConnected("retry-connection-id", ""))

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)
	assert.Equal(t, "retry-connection-id", client.Connection.ID())
}

func TestMockWebSocket_ReadDeadlineIsOnTheFakeClock(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			c.RespondWithSuccess(buildConnected("", ""))
		},
		AnswerClose: true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock)...)
	require.NoError(t, err)
	defer client.Close()

	states := recordConnectionStates(client.Connection)
	defer states.stop()
	states.WaitFor(t, ably.ConnectionStateConnected, utsConnectTimeout)
	_, err = mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)

	// With the server silent, the client gives up on the transport once its
	// read deadline passes, and reconnects.
	require.NoError(t, clock.WaitForTimer(context.Background(), ably.TimerReadDeadline))
	clock.Advance(utsMaxIdleInterval + time.Minute)

	_, err = mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)
	states.WaitFor(t, ably.ConnectionStateDisconnected, utsConnectTimeout)
}

func TestMockWebSocket_FramesUseTheDialledSubprotocol(t *testing.T) {
	for _, tc := range []struct {
		name   string
		binary bool
		isJSON bool
	}{
		{name: "json", binary: false, isJSON: true},
		{name: "msgpack", binary: true, isJSON: false},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			clock := utstest.NewClock()
			textFrames := utstest.NewStream[[]byte]()
			binaryFrames := utstest.NewStream[[]byte]()
			mock := NewMockWebSocket(clock, MockWebSocketConfig{
				OnConnectionAttempt: func(c *WSPendingConnection) {
					c.RespondWithSuccess(buildConnected("", ""))
				},
				OnTextDataFrame:   textFrames.Append,
				OnBinaryDataFrame: binaryFrames.Append,
				AnswerClose:       true,
			})

			client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock,
				ably.WithUseBinaryProtocol(tc.binary),
			)...)
			require.NoError(t, err)

			waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)
			client.Close()
			waitForConnectionState(t, client.Connection, ably.ConnectionStateClosed, utsConnectTimeout)

			frames := mock.FramesFromClient()
			require.Len(t, frames, 1, "the client sends CLOSE")
			assert.Equal(t, tc.isJSON, json.Valid(frames[0]))
			if tc.binary {
				assert.Equal(t, frames, binaryFrames.All())
				assert.Empty(t, textFrames.All())
			} else {
				assert.Equal(t, frames, textFrames.All())
				assert.Empty(t, binaryFrames.All())
			}

			var decoded map[string]any
			if tc.binary {
				require.NoError(t, utstest.UnmarshalMsgpack(frames[0], &decoded))
			} else {
				require.NoError(t, json.Unmarshal(frames[0], &decoded))
			}
			assert.EqualValues(t, ably.ActionClose, decoded["action"])
		})
	}
}

// Messages cross the mock as encoded frames, so the client and the test never
// hold the same message.
func TestMockWebSocket_ClientAndTestDoNotShareMessages(t *testing.T) {
	clock := utstest.NewClock()
	connected := buildConnected("original-id", "")
	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			c.RespondWithSuccess(connected)
		},
		AnswerClose: true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock)...)
	require.NoError(t, err)
	defer client.Close()

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)
	connected.ConnectionID = "changed-by-the-test"
	assert.Equal(t, "original-id", client.Connection.ID())
}

func TestMockWebSocket_SendFrameToClientDeliversRawBytes(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			c.RespondWithSuccess().SendFrameToClient(
				[]byte(`{"action":4,"connectionId":"raw-id","connectionDetails":{"connectionKey":"raw-key"}}`))
		},
		AnswerClose: true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock, ably.WithUseBinaryProtocol(false))...)
	require.NoError(t, err)
	defer client.Close()

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)
	assert.Equal(t, "raw-id", client.Connection.ID())
}

func TestMockWebSocket_AnswerAttach(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{
		OnConnectionAttempt: func(c *WSPendingConnection) {
			c.RespondWithSuccess(buildConnected("", ""))
		},
		AnswerAttach: true,
		AnswerClose:  true,
	})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock)...)
	require.NoError(t, err)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), utsConnectTimeout)
	defer cancel()

	channel := client.Channels.Get("test-channel")
	require.NoError(t, channel.Attach(ctx))
	assert.Equal(t, ably.ChannelStateAttached, channel.State())

	require.NoError(t, channel.Detach(ctx))
	assert.Equal(t, ably.ChannelStateDetached, channel.State())
}

// The await pattern: with no handler, the test answers the attempt itself.
func TestMockWebSocket_AwaitPattern(t *testing.T) {
	clock := utstest.NewClock()
	mock := NewMockWebSocket(clock, MockWebSocketConfig{AnswerClose: true})

	client, err := ably.NewRealtime(utsRealtimeOptions(clock, mock, ably.WithAutoConnect(false))...)
	require.NoError(t, err)
	defer client.Close()

	client.Connection.Connect()

	attempt, err := mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "main.realtime.ably.net", attempt.URL.Hostname())
	assert.Equal(t, utstest.MsgpackContentType, attempt.Protocol)
	attempt.RespondWithSuccess(buildConnected("await-connection-id", ""))

	waitForConnectionState(t, client.Connection, ably.ConnectionStateConnected, utsConnectTimeout)
	assert.Equal(t, "await-connection-id", client.Connection.ID())
}

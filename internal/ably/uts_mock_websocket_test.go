//go:build !integration
// +build !integration

// The mock WebSocket for UTS-derived realtime unit tests, implementing
// uts/realtime/unit/helpers/mock_websocket.md.
//
// It lives here rather than in internal/utstest because it implements ably.Conn,
// which only this package's test binary can name.
//
// The SDK's transport seam passes decoded protocol messages, but the mock does
// not pass them through as they are. Each message is encoded and decoded with
// the WebSocket transport's own frame codec, in the subprotocol the client
// dialled. So the client and the test never share a message, as over a real
// socket, and the bytes the client would put on the wire are available to the
// spec's raw data-frame hooks.

package ably_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/url"
	"sync"
	"syscall"
	"time"

	"github.com/ably/ably-pubsub-go/v2/internal/ably"
	"github.com/ably/ably-pubsub-go/v2/internal/utstest"
)

// MockEventType classifies the entries in a MockWebSocket's event timeline.
type MockEventType string

const (
	EventConnectionAttempt MockEventType = "CONNECTION_ATTEMPT"
	EventConnectionSuccess MockEventType = "CONNECTION_SUCCESS"
	EventConnectionFailure MockEventType = "CONNECTION_FAILURE"
	EventMessageFromClient MockEventType = "MESSAGE_FROM_CLIENT"
	EventMessageToClient   MockEventType = "MESSAGE_TO_CLIENT"
	EventServerDisconnect  MockEventType = "SERVER_DISCONNECT"
	EventClientClose       MockEventType = "CLIENT_CLOSE"
)

// MockEvent is one entry in the timeline. Its timestamp comes from the fake
// clock.
type MockEvent struct {
	Type      MockEventType
	Timestamp time.Time
	Data      any
}

// ClientCloseEvent records the client closing the transport. The transport
// interface passes no close code or reason, so it has neither.
type ClientCloseEvent struct{}

// MockWebSocketConfig configures the handler pattern. Leave a handler nil to use
// the await pattern for that phase.
type MockWebSocketConfig struct {
	// OnConnectionAttempt is called for every dial. If nil, attempts queue for
	// WaitForConnectionAttempt.
	OnConnectionAttempt func(*WSPendingConnection)

	// OnMessageFromClient is called for every protocol message the client
	// sends. The message is also queued for WaitForMessageFromClient.
	OnMessageFromClient func(*ably.ProtocolMessage)

	// OnTextDataFrame and OnBinaryDataFrame are the spec's raw frame hooks.
	// They receive the bytes the client would put on the wire, which is the
	// only way to assert on the encoding itself: once decoded, an omitted
	// field and a zero one look the same. JSON travels in text frames and
	// msgpack in binary frames, so which hook is called follows the dialled
	// subprotocol.
	OnTextDataFrame   func([]byte)
	OnBinaryDataFrame func([]byte)

	// AnswerClose makes the mock answer CLOSE with CLOSED. The spec's mock
	// has no such option, but a test that closes a connection needs it: the
	// client waits for CLOSED (RTN12b), and under a fake clock no read
	// deadline expires to end the wait.
	AnswerClose bool

	// AnswerAttach makes the mock answer ATTACH with ATTACHED and DETACH with
	// DETACHED, for the channel named in the request.
	AnswerAttach bool
}

// MockWebSocket intercepts the client's WebSocket dials. Install it with
//
//	ably.WithDial(mock.Dial())
//
// It must use the client's fake clock. The client computes its read deadline
// from the clock, but the waiting happens in the mock's Receive, so a mock on
// real time would wait on a timer the fake clock never sees.
type MockWebSocket struct {
	clock  *utstest.Clock
	config MockWebSocketConfig

	mtx        sync.Mutex
	traffic    *wsTraffic
	activeConn *MockWSConn
}

// wsTraffic is what a MockWebSocket has recorded, and the read positions of its
// Wait methods.
//
// events is the whole timeline. The other streams hold one kind of entry each,
// for the Wait methods to read. Streams never drop and never block the client,
// and each cursor holds its own position. That removes the race the spec warns
// about, where the wait for the next attempt has to be set up before
// responding to the current one.
type wsTraffic struct {
	events      *utstest.Stream[MockEvent]
	attempts    *utstest.Stream[*WSPendingConnection]
	fromClient  *utstest.Stream[*ably.ProtocolMessage]
	frames      *utstest.Stream[[]byte]
	clientClose *utstest.Stream[ClientCloseEvent]

	attemptCursor     *utstest.Cursor[*WSPendingConnection]
	fromClientCursor  *utstest.Cursor[*ably.ProtocolMessage]
	clientCloseCursor *utstest.Cursor[ClientCloseEvent]
}

func newWSTraffic() *wsTraffic {
	t := &wsTraffic{
		events:      utstest.NewStream[MockEvent](),
		attempts:    utstest.NewStream[*WSPendingConnection](),
		fromClient:  utstest.NewStream[*ably.ProtocolMessage](),
		frames:      utstest.NewStream[[]byte](),
		clientClose: utstest.NewStream[ClientCloseEvent](),
	}
	t.attemptCursor = t.attempts.Cursor()
	t.fromClientCursor = t.fromClient.Cursor()
	t.clientCloseCursor = t.clientClose.Cursor()
	return t
}

// NewMockWebSocket returns a mock on clock, configured by cfg.
func NewMockWebSocket(clock *utstest.Clock, cfg MockWebSocketConfig) *MockWebSocket {
	return &MockWebSocket{
		clock:   clock,
		config:  cfg,
		traffic: newWSTraffic(),
	}
}

func (m *MockWebSocket) current() *wsTraffic {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.traffic
}

// Dial returns the function to install with ably.WithDial.
func (m *MockWebSocket) Dial() func(string, *url.URL, time.Duration) (ably.Conn, error) {
	return func(subprotocol string, u *url.URL, timeout time.Duration) (ably.Conn, error) {
		attempt := &WSPendingConnection{
			URL:       u,
			Protocol:  subprotocol,
			Timestamp: m.clock.Now(),
			mock:      m,
			resolved:  make(chan struct{}),
		}

		// Recorded whether or not there is a handler, so that a test using
		// the handler pattern can still inspect or wait for attempts.
		m.current().attempts.Append(attempt)
		m.record(EventConnectionAttempt, attempt)

		if handler := m.config.OnConnectionAttempt; handler != nil {
			handler(attempt)
		}

		// A test answers an attempt straight away. The real-time limit only
		// stops a test that never answers from hanging.
		select {
		case <-attempt.resolved:
		case <-time.After(utstest.DefaultWaitTimeout):
			return nil, fmt.Errorf("utstest: connection attempt to %v was not answered within %v", u, utstest.DefaultWaitTimeout)
		}

		if attempt.err != nil {
			m.record(EventConnectionFailure, attempt.err)
			return nil, attempt.err
		}

		m.mtx.Lock()
		m.activeConn = attempt.conn
		m.mtx.Unlock()

		m.record(EventConnectionSuccess, attempt)
		return attempt.conn, nil
	}
}

// Events returns the timeline so far, in order.
func (m *MockWebSocket) Events() []MockEvent { return m.current().events.All() }

// EventsOfType returns the entries in the timeline of type t, in order.
func (m *MockWebSocket) EventsOfType(t MockEventType) []MockEvent {
	var out []MockEvent
	for _, e := range m.Events() {
		if e.Type == t {
			out = append(out, e)
		}
	}
	return out
}

// ConnectionAttempts returns every dial so far, in order.
func (m *MockWebSocket) ConnectionAttempts() []*WSPendingConnection {
	return m.current().attempts.All()
}

// MessagesFromClient returns every protocol message the client has sent so
// far, in order.
func (m *MockWebSocket) MessagesFromClient() []*ably.ProtocolMessage {
	return m.current().fromClient.All()
}

// FramesFromClient returns the bytes of every frame the client has sent so
// far, in order. They are what OnTextDataFrame and OnBinaryDataFrame receive.
func (m *MockWebSocket) FramesFromClient() [][]byte { return m.current().frames.All() }

// ActiveConnection returns the most recently established connection, or nil.
func (m *MockWebSocket) ActiveConnection() *MockWSConn {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.activeConn
}

// WaitForConnectionAttempt blocks until the next dial. If ctx carries no
// deadline, utstest.DefaultWaitTimeout applies.
//
// An attempt made while the test is busy is still returned when the test next
// calls this, so there is no need to start waiting for a retry before
// answering the current attempt.
func (m *MockWebSocket) WaitForConnectionAttempt(ctx context.Context) (*WSPendingConnection, error) {
	return m.current().attemptCursor.Next(ctx, "a WebSocket connection attempt")
}

// WaitForMessageFromClient blocks until the client sends its next protocol
// message.
func (m *MockWebSocket) WaitForMessageFromClient(ctx context.Context) (*ably.ProtocolMessage, error) {
	return m.current().fromClientCursor.Next(ctx, "a protocol message from the client")
}

// WaitForMessageFromClientMatching blocks until the client sends a protocol
// message for which match returns true, skipping the others. what describes
// the message for the error returned if ctx ends first.
func (m *MockWebSocket) WaitForMessageFromClientMatching(ctx context.Context, what string, match func(*ably.ProtocolMessage) bool) (*ably.ProtocolMessage, error) {
	return m.current().fromClientCursor.NextMatching(ctx, what, match)
}

// WaitForClientClose blocks until the client closes the transport.
func (m *MockWebSocket) WaitForClientClose(ctx context.Context) (ClientCloseEvent, error) {
	return m.current().clientCloseCursor.Next(ctx, "the client to close the connection")
}

// Reset forgets everything recorded so far and the active connection.
func (m *MockWebSocket) Reset() {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.traffic = newWSTraffic()
	m.activeConn = nil
}

func (m *MockWebSocket) record(t MockEventType, data any) {
	m.current().events.Append(MockEvent{Type: t, Timestamp: m.clock.Now(), Data: data})
}

// WSPendingConnection is a dial waiting for the test to answer it.
type WSPendingConnection struct {
	// URL is the URL the client dialled, including the query.
	URL *url.URL
	// Protocol is the subprotocol the client asked for, "application/json"
	// or "application/x-msgpack".
	Protocol string
	// Timestamp is the fake time of the attempt.
	Timestamp time.Time

	mock     *MockWebSocket
	once     sync.Once
	resolved chan struct{}
	conn     *MockWSConn
	err      error
}

func (c *WSPendingConnection) resolve(conn *MockWSConn, err error) {
	c.once.Do(func() {
		c.conn, c.err = conn, err
		close(c.resolved)
	})
}

// RespondWithSuccess establishes the connection and returns it. msgs are
// queued for the client before the dial returns, so the client has stored the
// connection before it reads them, which is the order mock_websocket.md
// requires.
func (c *WSPendingConnection) RespondWithSuccess(msgs ...*ably.ProtocolMessage) *MockWSConn {
	conn := newMockWSConn(c.mock, c.Protocol)
	for _, msg := range msgs {
		conn.SendToClient(msg)
	}
	c.resolve(conn, nil)
	return conn
}

// RespondWithRefused fails the dial as a refused TCP connection.
func (c *WSPendingConnection) RespondWithRefused() {
	c.resolve(nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})
}

// RespondWithTimeout fails the dial as an unresponsive host.
func (c *WSPendingConnection) RespondWithTimeout() {
	c.resolve(nil, &net.OpError{Op: "dial", Net: "tcp", Err: errTimeout{}})
}

// RespondWithDNSError fails the dial as a failed DNS lookup.
func (c *WSPendingConnection) RespondWithDNSError() {
	c.resolve(nil, &net.OpError{
		Op:  "dial",
		Net: "tcp",
		Err: &net.DNSError{Err: "no such host", Name: c.URL.Hostname(), IsNotFound: true},
	})
}

// RespondWithError establishes the connection and sends msg, a
// connection-level ERROR. If thenClose is true, the mock then closes the
// connection, as the server does after an ERROR that names no channel.
func (c *WSPendingConnection) RespondWithError(msg *ably.ProtocolMessage, thenClose bool) {
	conn := newMockWSConn(c.mock, c.Protocol)
	if thenClose {
		conn.SendToClientAndClose(msg)
	} else {
		conn.SendToClient(msg)
	}
	c.resolve(conn, nil)
}

// MockWSConn is an established mock connection. It implements ably.Conn.
type MockWSConn struct {
	mock        *MockWebSocket
	subprotocol string

	mtx      sync.Mutex
	toClient [][]byte
	// waiting is closed and replaced whenever the fields above change, to
	// wake Receive.
	waiting chan struct{}
	eof     bool
	eofErr  error
	closed  bool
}

func newMockWSConn(m *MockWebSocket, subprotocol string) *MockWSConn {
	return &MockWSConn{mock: m, subprotocol: subprotocol, waiting: make(chan struct{})}
}

// Send implements ably.Conn. It records msg as the client sending it, and never
// blocks.
func (c *MockWSConn) Send(msg *ably.ProtocolMessage) error {
	c.mtx.Lock()
	closed := c.closed
	c.mtx.Unlock()
	if closed {
		return io.EOF
	}

	frame, err := ably.EncodeFrame(c.subprotocol, msg)
	if err != nil {
		return err
	}
	c.mock.current().frames.Append(frame)
	if c.subprotocol == utstest.MsgpackContentType {
		if hook := c.mock.config.OnBinaryDataFrame; hook != nil {
			hook(frame)
		}
	} else if hook := c.mock.config.OnTextDataFrame; hook != nil {
		hook(frame)
	}

	// The test gets its own copy, decoded from the frame, so that it never
	// reads a message the client may still be changing.
	sent, err := ably.DecodeFrame(c.subprotocol, frame)
	if err != nil {
		return fmt.Errorf("utstest: decoding a frame from the client: %w", err)
	}
	c.mock.record(EventMessageFromClient, sent)
	c.mock.current().fromClient.Append(sent)

	if handler := c.mock.config.OnMessageFromClient; handler != nil {
		handler(sent)
	}

	if c.mock.config.AnswerClose && sent.Action == ably.ActionClose {
		c.SendToClient(buildClosed())
	}
	if c.mock.config.AnswerAttach {
		switch sent.Action {
		case ably.ActionAttach:
			c.SendToClient(buildAttached(sent.Channel))
		case ably.ActionDetach:
			c.SendToClient(buildDetached(sent.Channel))
		}
	}

	return nil
}

// Receive implements ably.Conn. The deadline is on the fake clock, so a test
// expires it by advancing the clock. A zero deadline never expires.
func (c *MockWSConn) Receive(deadline time.Time) (*ably.ProtocolMessage, error) {
	for {
		c.mtx.Lock()
		if len(c.toClient) > 0 {
			frame := c.toClient[0]
			c.toClient = c.toClient[1:]
			c.mtx.Unlock()
			return ably.DecodeFrame(c.subprotocol, frame)
		}
		if c.eof {
			err := c.eofErr
			c.mtx.Unlock()
			if err == nil {
				err = io.EOF
			}
			return nil, err
		}
		waiting := c.waiting
		c.mtx.Unlock()

		if !c.wait(waiting, deadline) {
			return nil, errTimeout{}
		}
	}
}

// wait blocks until waiting is closed or the deadline passes, and reports
// whether waiting was closed.
func (c *MockWSConn) wait(waiting <-chan struct{}, deadline time.Time) bool {
	if deadline.IsZero() {
		<-waiting
		return true
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	timeout := c.mock.clock.After(ctx, deadline.Sub(c.mock.clock.Now()), ably.TimerReadDeadline)

	select {
	case <-waiting:
		return true
	case <-timeout:
		return false
	}
}

// Close implements ably.Conn, and records the client closing the connection.
func (c *MockWSConn) Close() error {
	c.mtx.Lock()
	if c.closed {
		c.mtx.Unlock()
		return nil
	}
	c.closed = true
	c.eof = true
	c.wakeLocked()
	c.mtx.Unlock()

	c.mock.record(EventClientClose, ClientCloseEvent{})
	c.mock.current().clientClose.Append(ClientCloseEvent{})
	return nil
}

// SendToClient sends msg to the client.
func (c *MockWSConn) SendToClient(msg *ably.ProtocolMessage) {
	c.SendFrameToClient(c.encode(msg))
	c.mock.record(EventMessageToClient, msg)
}

// SendFrameToClient sends frame to the client as it is, without encoding it.
// It is for specs about malformed or hand-built frames. Other tests use
// SendToClient.
func (c *MockWSConn) SendFrameToClient(frame []byte) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	c.toClient = append(c.toClient, frame)
	c.wakeLocked()
}

// SendToClientAndClose sends msg to the client and then closes the
// connection. Use it for DISCONNECTED, and for an ERROR that names no channel,
// because the server always closes the connection after sending those.
func (c *MockWSConn) SendToClientAndClose(msg *ably.ProtocolMessage) {
	frame := c.encode(msg)

	c.mtx.Lock()
	c.toClient = append(c.toClient, frame)
	c.eof = true
	c.wakeLocked()
	c.mtx.Unlock()

	c.mock.record(EventMessageToClient, msg)
	c.mock.record(EventServerDisconnect, msg)
}

// SimulateDisconnect drops the connection without sending anything, as an
// unexpected transport failure does. The client reads err, or io.EOF if err is
// nil.
func (c *MockWSConn) SimulateDisconnect(err error) {
	c.mtx.Lock()
	c.eof = true
	c.eofErr = err
	c.wakeLocked()
	c.mtx.Unlock()

	c.mock.record(EventServerDisconnect, err)
}

// encode encodes msg for the connection's subprotocol. It panics on failure,
// because that means the test built a message that cannot be encoded.
func (c *MockWSConn) encode(msg *ably.ProtocolMessage) []byte {
	frame, err := ably.EncodeFrame(c.subprotocol, msg)
	if err != nil {
		panic(fmt.Sprintf("utstest: encoding %#v for the client: %v", msg, err))
	}
	return frame
}

func (c *MockWSConn) wakeLocked() {
	close(c.waiting)
	c.waiting = make(chan struct{})
}

var _ ably.Conn = (*MockWSConn)(nil)

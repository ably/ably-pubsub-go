package ably

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ably/ably-pubsub-go/v2/internal/ably/internal/ablyutil"
	"github.com/coder/websocket"
)

type proto int

const (
	jsonProto proto = iota
	msgpackProto
)

type websocketConn struct {
	conn  *websocket.Conn
	proto proto
}

type websocketErr struct {
	err  error
	resp *http.Response
}

// websocketErr implements the builtin error interface.
func (e *websocketErr) Error() string {
	return e.err.Error()
}

// Unwrap implements the implicit interface that errors.Unwrap understands.
func (e *websocketErr) Unwrap() error {
	return e.err
}

func (ws *websocketConn) Send(msg *protocolMessage) error {
	frame, err := encodeFrame(ws.proto, msg)
	if err != nil {
		return err
	}
	typ := websocket.MessageText
	if ws.proto == msgpackProto {
		typ = websocket.MessageBinary
	}
	return ws.conn.Write(context.Background(), typ, frame)
}

func (ws *websocketConn) Receive(deadline time.Time) (*protocolMessage, error) {
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	if deadline.IsZero() {
		ctx = context.Background()
	} else {
		ctx, cancel = context.WithDeadline(context.Background(), deadline)
		defer cancel()
	}
	_, data, err := ws.conn.Read(ctx)
	if err != nil {
		return nil, err
	}
	return decodeFrame(ws.proto, data)
}

// encodeFrame encodes msg as the payload of one WebSocket data frame. JSON
// travels in text frames and msgpack in binary frames.
func encodeFrame(p proto, msg *protocolMessage) ([]byte, error) {
	if p == msgpackProto {
		return ablyutil.MarshalMsgpack(msg)
	}
	return json.Marshal(msg)
}

// decodeFrame decodes the payload of one WebSocket data frame.
func decodeFrame(p proto, frame []byte) (*protocolMessage, error) {
	msg := &protocolMessage{}
	var err error
	if p == msgpackProto {
		err = ablyutil.UnmarshalMsgpack(frame, msg)
	} else {
		err = json.Unmarshal(frame, msg)
	}
	if err != nil {
		return nil, err
	}
	return msg, nil
}

func (ws *websocketConn) Close() error {
	return ws.conn.Close(websocket.StatusNormalClosure, "")
}

func dialWebsocket(proto string, u *url.URL, timeout time.Duration, agents map[string]string) (*websocketConn, error) {
	p, err := protoFromSubprotocol(proto)
	if err != nil {
		return nil, err
	}
	ws := &websocketConn{proto: p}
	// Starts a raw websocket connection with server
	conn, resp, err := dialWebsocketTimeout(u.String(), "https://"+u.Host, timeout, agents)
	if err != nil {
		return nil, &websocketErr{err: err, resp: resp}
	}
	ws.conn = conn
	return ws, nil
}

// protoFromSubprotocol returns the encoding a WebSocket subprotocol names.
func protoFromSubprotocol(subprotocol string) (proto, error) {
	switch subprotocol {
	case "application/json":
		return jsonProto, nil
	case "application/x-msgpack":
		return msgpackProto, nil
	default:
		return 0, errors.New(`invalid protocol "` + subprotocol + `"`)
	}
}

// dialWebsocketTimeout dials the websocket with a timeout.
func dialWebsocketTimeout(uri, origin string, timeout time.Duration, agents map[string]string) (*websocket.Conn, *http.Response, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var ops websocket.DialOptions
	ops.HTTPHeader = make(http.Header)
	ops.HTTPHeader.Add(ablyAgentHeader, ablyAgentIdentifier(agents))

	c, resp, err := websocket.Dial(ctx, uri, &ops)

	if err != nil {
		return nil, resp, err
	}

	return c, resp, nil
}

func unwrapConn(c conn) conn {
	u, ok := c.(interface {
		Unwrap() conn
	})
	if !ok {
		return c
	}
	return unwrapConn(u.Unwrap())
}

func extractHttpResponseFromError(err error) *http.Response {
	wsErr, ok := err.(*websocketErr)
	if ok {
		return wsErr.resp
	}
	return nil
}

// isMessageTooBigErr reports whether err is the error coder/websocket returns
// when an incoming message exceeds the connection's read limit. This condition
// is not recoverable by resuming — the same oversized message would be
// redelivered — so the connection should fail rather than reconnect.
//
// coder/websocket's limitReader returns a plain fmt.Errorf("read limited at N
// bytes") (not a CloseError) on the read that trips the limit, and only emits a
// StatusMessageTooBig close frame to the peer. There is no exported sentinel, so
// match the message text as well as the close status (the latter covers the
// case where the peer initiated the too-big close).
func isMessageTooBigErr(err error) bool {
	if err == nil {
		return false
	}
	if websocket.CloseStatus(err) == websocket.StatusMessageTooBig {
		return true
	}
	return strings.Contains(err.Error(), "read limited at")
}

func setConnectionReadLimit(c conn, readLimit int64) error {
	unwrappedConn := unwrapConn(c)
	websocketConn, ok := unwrappedConn.(*websocketConn)
	if !ok {
		return errors.New("cannot set readlimit for connection, connection does not use github.com/coder/websocket")
	}
	websocketConn.conn.SetReadLimit(readLimit)
	return nil
}

package utstest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// MockHTTPClient intercepts the HTTP traffic of a REST client. Install it with
//
//	ably.WithHTTPClient(mock.Client())
//
// UTS models an HTTP call in two phases, a connection attempt and then the request
// itself, so that connection-level failures such as refused, DNS and connect
// timeout can be distinguished from request-level ones. Go's http.Client exposes a
// single RoundTrip, so, as in ably-js, each RoundTrip is mapped onto one connection
// attempt followed by one request. Connection reuse is not modelled, and every
// request raises a fresh connection attempt.
type MockHTTPClient struct {
	onConnectionAttempt func(*PendingConnection)
	onRequest           func(*PendingRequest)

	// mtx guards traffic, which Reset replaces while the SDK may be sending.
	mtx     sync.Mutex
	traffic *httpTraffic
}

// httpTraffic is what a MockHTTPClient has recorded, and the read positions of
// its Wait methods.
//
// The traffic is recorded in streams rather than channels, so nothing is
// dropped, the SDK is never blocked by an unread queue, and each cursor holds
// its own position. See Stream for why that matters.
type httpTraffic struct {
	connections *Stream[*PendingConnection]
	requests    *Stream[*PendingRequest]

	connCursor *Cursor[*PendingConnection]
	reqCursor  *Cursor[*PendingRequest]
}

func newHTTPTraffic() *httpTraffic {
	t := &httpTraffic{
		connections: NewStream[*PendingConnection](),
		requests:    NewStream[*PendingRequest](),
	}
	t.connCursor = t.connections.Cursor()
	t.reqCursor = t.requests.Cursor()
	return t
}

// MockHTTPConfig configures the handler pattern. Leave a handler nil to use the
// await pattern for that phase.
type MockHTTPConfig struct {
	// OnConnectionAttempt is called for every connection attempt. If nil,
	// connection attempts queue for WaitForConnectionAttempt.
	OnConnectionAttempt func(*PendingConnection)

	// OnRequest is called for every request whose connection succeeded. If
	// nil, requests queue for WaitForRequest.
	OnRequest func(*PendingRequest)
}

// NewMockHTTPClient returns a mock configured by cfg.
func NewMockHTTPClient(cfg MockHTTPConfig) *MockHTTPClient {
	return &MockHTTPClient{
		onConnectionAttempt: cfg.OnConnectionAttempt,
		onRequest:           cfg.OnRequest,
		traffic:             newHTTPTraffic(),
	}
}

// Client returns an *http.Client that routes through the mock. A test that
// needs a request timeout can set the returned client's Timeout field.
func (m *MockHTTPClient) Client() *http.Client {
	return &http.Client{Transport: m}
}

func (m *MockHTTPClient) current() *httpTraffic {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.traffic
}

// Reset forgets every connection attempt and request recorded so far. Attempts
// and requests in flight are still answered by the test as before.
func (m *MockHTTPClient) Reset() {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.traffic = newHTTPTraffic()
}

// Connections returns every connection attempt seen so far, in order.
func (m *MockHTTPClient) Connections() []*PendingConnection { return m.current().connections.All() }

// Requests returns every request seen so far, in order.
func (m *MockHTTPClient) Requests() []*PendingRequest { return m.current().requests.All() }

// WaitForConnectionAttempt blocks until the next connection attempt. If ctx
// carries no deadline, DefaultWaitTimeout applies.
//
// This is the await pattern of mock_http.md. Use it when the response depends
// on the attempt, or on state the test only knows at that point. When the
// response is known in advance, configure a MockHTTPConfig handler instead.
func (m *MockHTTPClient) WaitForConnectionAttempt(ctx context.Context) (*PendingConnection, error) {
	return m.current().connCursor.Next(ctx, "a connection attempt")
}

// WaitForRequest blocks until the next request. If ctx carries no deadline,
// DefaultWaitTimeout applies.
//
// This is the await pattern of mock_http.md. See WaitForConnectionAttempt.
func (m *MockHTTPClient) WaitForRequest(ctx context.Context) (*PendingRequest, error) {
	return m.current().reqCursor.Next(ctx, "a request")
}

// RoundTrip implements http.RoundTripper.
func (m *MockHTTPClient) RoundTrip(req *http.Request) (*http.Response, error) {
	conn := newPendingConnection(req.URL)

	// Recorded whether or not there is a handler, so that a test using the
	// handler pattern can still inspect or wait for attempts.
	m.current().connections.Append(conn)
	if m.onConnectionAttempt != nil {
		m.onConnectionAttempt(conn)
	}

	if err := conn.wait(req.Context()); err != nil {
		return nil, err
	}

	pending, err := newPendingRequest(req)
	if err != nil {
		return nil, err
	}

	m.current().requests.Append(pending)
	if m.onRequest != nil {
		m.onRequest(pending)
	}

	return pending.wait(req.Context())
}

// PendingConnection is a connection attempt awaiting a verdict from the test.
type PendingConnection struct {
	// Host is the target hostname.
	Host string
	// Port is the target port, defaulted from the scheme when not explicit.
	Port int
	// TLS reports whether the attempt is to an https endpoint.
	TLS bool
	// Timestamp is when the attempt was made.
	Timestamp time.Time

	once sync.Once
	done chan struct{}
	err  error
}

func newPendingConnection(u *url.URL) *PendingConnection {
	tls := u.Scheme == "https"
	port := 80
	if tls {
		port = 443
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err == nil {
			port = n
		}
	}
	return &PendingConnection{
		Host:      u.Hostname(),
		Port:      port,
		TLS:       tls,
		Timestamp: time.Now(),
		done:      make(chan struct{}),
	}
}

func (c *PendingConnection) resolve(err error) {
	c.once.Do(func() {
		c.err = err
		close(c.done)
	})
}

func (c *PendingConnection) wait(ctx context.Context) error {
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RespondWithSuccess allows the request phase to proceed.
func (c *PendingConnection) RespondWithSuccess() { c.resolve(nil) }

// RespondWithRefused fails the attempt as a TCP connection refused.
func (c *PendingConnection) RespondWithRefused() {
	c.resolve(&net.OpError{
		Op:   "dial",
		Net:  "tcp",
		Addr: &net.TCPAddr{Port: c.Port},
		Err:  syscall.ECONNREFUSED,
	})
}

// RespondWithTimeout fails the attempt as an unresponsive host: the returned
// error reports Timeout() == true, as a real connect timeout does.
func (c *PendingConnection) RespondWithTimeout() {
	c.resolve(&net.OpError{
		Op:   "dial",
		Net:  "tcp",
		Addr: &net.TCPAddr{Port: c.Port},
		Err:  errTimeout{},
	})
}

// RespondWithDNSError fails the attempt as a DNS resolution failure.
func (c *PendingConnection) RespondWithDNSError() {
	c.resolve(&net.OpError{
		Op:  "dial",
		Net: "tcp",
		Err: &net.DNSError{
			Err:        "no such host",
			Name:       c.Host,
			IsNotFound: true,
		},
	})
}

// PendingRequest is a request awaiting a response from the test.
type PendingRequest struct {
	// URL is the full request URL.
	URL *url.URL
	// Method is the HTTP method.
	Method string
	// Path is the URL path, e.g. "/time".
	Path string
	// Headers are the request headers.
	Headers http.Header
	// Body is the request body, read in full.
	Body []byte
	// Timestamp is when the request was made.
	Timestamp time.Time

	req  *http.Request
	once sync.Once
	done chan struct{}
	resp *http.Response
	err  error
}

func newPendingRequest(req *http.Request) (*PendingRequest, error) {
	var body []byte
	if req.Body != nil {
		var err error
		body, err = io.ReadAll(req.Body)
		if err != nil {
			return nil, fmt.Errorf("utstest: reading request body: %w", err)
		}
		req.Body.Close()
	}
	return &PendingRequest{
		URL:       req.URL,
		Method:    req.Method,
		Path:      req.URL.Path,
		Headers:   req.Header.Clone(),
		Body:      body,
		Timestamp: time.Now(),
		req:       req,
		done:      make(chan struct{}),
	}, nil
}

// Header returns the first value of the named request header, or "" if absent.
func (r *PendingRequest) Header(name string) string { return r.Headers.Get(name) }

// HasHeader reports whether the named request header was sent.
func (r *PendingRequest) HasHeader(name string) bool {
	_, ok := r.Headers[http.CanonicalHeaderKey(name)]
	return ok
}

// DecodeBody unmarshals the JSON request body into dst.
func (r *PendingRequest) DecodeBody(dst any) error {
	return json.Unmarshal(r.Body, dst)
}

func (r *PendingRequest) resolve(resp *http.Response, err error) {
	r.once.Do(func() {
		r.resp, r.err = resp, err
		close(r.done)
	})
}

func (r *PendingRequest) wait(ctx context.Context) (*http.Response, error) {
	select {
	case <-r.done:
		return r.resp, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// RespondWith returns an HTTP response. body is sent verbatim if it is []byte
// or string, and JSON-encoded otherwise; a nil body sends no content. The
// Content-Type defaults to application/json and may be overridden via headers.
func (r *PendingRequest) RespondWith(status int, body any, headers ...http.Header) {
	resp, err := buildResponse(r.req, status, body, headers...)
	r.resolve(resp, err)
}

// RespondWithDelay is RespondWith after a real delay, for tests that need the
// response to land after some other event.
func (r *PendingRequest) RespondWithDelay(delay time.Duration, status int, body any, headers ...http.Header) {
	go func() {
		time.Sleep(delay)
		r.RespondWith(status, body, headers...)
	}()
}

// RespondWithTimeout leaves the request unanswered, so it fails when the
// client's own timeout or the request context expires.
func (r *PendingRequest) RespondWithTimeout() {
	go func() {
		<-r.req.Context().Done()
		r.resolve(nil, &net.OpError{Op: "read", Net: "tcp", Err: errTimeout{}})
	}()
}

func buildResponse(req *http.Request, status int, body any, headers ...http.Header) (*http.Response, error) {
	var raw []byte
	switch b := body.(type) {
	case nil:
	case []byte:
		raw = b
	case string:
		raw = []byte(b)
	default:
		var err error
		raw, err = json.Marshal(b)
		if err != nil {
			return nil, fmt.Errorf("utstest: encoding response body: %w", err)
		}
	}

	header := http.Header{}
	if body != nil {
		header.Set("Content-Type", "application/json")
	}
	for _, h := range headers {
		for k, vs := range h {
			header[http.CanonicalHeaderKey(k)] = append([]string(nil), vs...)
		}
	}

	return &http.Response{
		Status:        http.StatusText(status),
		StatusCode:    status,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          io.NopCloser(bytes.NewReader(raw)),
		ContentLength: int64(len(raw)),
		Request:       req,
	}, nil
}

// errTimeout is a net.Error reporting a timeout, so that code branching on
// net.Error.Timeout() behaves as it would against a real unresponsive peer.
type errTimeout struct{}

func (errTimeout) Error() string   { return "i/o timeout" }
func (errTimeout) Timeout() bool   { return true }
func (errTimeout) Temporary() bool { return true }

var _ net.Error = errTimeout{}

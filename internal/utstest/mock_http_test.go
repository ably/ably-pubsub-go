//go:build !integration
// +build !integration

package utstest

import (
	"context"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The await pattern of mock_http.md: no handlers configured, so the test
// drives both phases itself while the request is in flight.
func TestMockHTTPClient_WaitForPhases(t *testing.T) {
	mock := NewMockHTTPClient(MockHTTPConfig{})

	type result struct {
		resp *http.Response
		err  error
	}
	done := make(chan result, 1)

	go func() {
		req, err := http.NewRequestWithContext(context.Background(), "GET", "https://rest.ably.io/time", nil)
		if err != nil {
			done <- result{err: err}
			return
		}
		resp, err := mock.Client().Do(req)
		done <- result{resp, err}
	}()

	conn, err := mock.WaitForConnectionAttempt(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "rest.ably.io", conn.Host)
	assert.Equal(t, 443, conn.Port)
	assert.True(t, conn.TLS)
	conn.RespondWithSuccess()

	pending, err := mock.WaitForRequest(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "GET", pending.Method)
	assert.Equal(t, "/time", pending.Path)
	pending.RespondWith(200, []int64{1704067200000})

	got := <-done
	require.NoError(t, got.err)
	defer got.resp.Body.Close()
	assert.Equal(t, 200, got.resp.StatusCode)
	assert.Equal(t, "application/json", got.resp.Header.Get("Content-Type"))
}

// Connection-level failures must present as the real net errors they stand in
// for, so that SDK code branching on them (fallback hosts, retries) behaves as
// it would against a real network.
func TestMockHTTPClient_ConnectionFailures(t *testing.T) {
	tests := []struct {
		name   string
		fail   func(*PendingConnection)
		assert func(*testing.T, error)
	}{{
		name: "refused",
		fail: (*PendingConnection).RespondWithRefused,
		assert: func(t *testing.T, err error) {
			assert.ErrorIs(t, err, syscall.ECONNREFUSED)
		},
	}, {
		name: "timeout",
		fail: (*PendingConnection).RespondWithTimeout,
		assert: func(t *testing.T, err error) {
			var netErr net.Error
			require.ErrorAs(t, err, &netErr)
			assert.True(t, netErr.Timeout(), "error must report Timeout() == true")
		},
	}, {
		name: "dns",
		fail: (*PendingConnection).RespondWithDNSError,
		assert: func(t *testing.T, err error) {
			var dnsErr *net.DNSError
			require.ErrorAs(t, err, &dnsErr)
			assert.Equal(t, "rest.ably.io", dnsErr.Name)
		},
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockHTTPClient(MockHTTPConfig{
				OnConnectionAttempt: tc.fail,
				OnRequest: func(r *PendingRequest) {
					t.Error("request phase must not be reached after a connection failure")
				},
			})

			req, err := http.NewRequestWithContext(context.Background(), "GET", "https://rest.ably.io/time", nil)
			require.NoError(t, err)

			_, err = mock.Client().Do(req)
			require.Error(t, err)
			tc.assert(t, err)
		})
	}
}

func TestMockHTTPClient_WaitForRequestTimesOut(t *testing.T) {
	mock := NewMockHTTPClient(MockHTTPConfig{})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := mock.WaitForRequest(ctx)
	assert.ErrorIs(t, err, ErrWaitTimeout)
}

func TestMockHTTPClient_RecordsRequests(t *testing.T) {
	mock := NewMockHTTPClient(MockHTTPConfig{
		OnConnectionAttempt: (*PendingConnection).RespondWithSuccess,
		OnRequest: func(r *PendingRequest) {
			r.RespondWith(200, map[string]string{"ok": "yes"})
		},
	})

	for _, path := range []string{"/time", "/stats"} {
		req, err := http.NewRequestWithContext(context.Background(), "GET", "https://rest.ably.io"+path, nil)
		require.NoError(t, err)
		resp, err := mock.Client().Do(req)
		require.NoError(t, err)
		resp.Body.Close()
	}

	require.Len(t, mock.Requests(), 2)
	assert.Equal(t, "/time", mock.Requests()[0].Path)
	assert.Equal(t, "/stats", mock.Requests()[1].Path)
	assert.Len(t, mock.Connections(), 2)

	mock.Reset()
	assert.Empty(t, mock.Requests())
	assert.Empty(t, mock.Connections())
}

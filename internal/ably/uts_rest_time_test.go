//go:build !integration
// +build !integration

// Derived from the UTS spec uts/rest/unit/time.md (RSC16).

package ably_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ably/ably-pubsub-go/v2/internal/ably"
	"github.com/ably/ably-pubsub-go/v2/internal/utstest"
)

// serverTimeMS is the server time throughout uts/rest/unit/time.md,
// 2024-01-01 00:00:00 UTC.
const serverTimeMS int64 = 1704067200000

// UTS: rest/unit/RSC16/returns-server-time-0
func TestUTS_RSC16_TimeReturnsServerTime(t *testing.T) {
	mock := utstest.NewMockHTTPClient(utstest.MockHTTPConfig{
		OnConnectionAttempt: func(c *utstest.PendingConnection) { c.RespondWithSuccess() },
		OnRequest: func(r *utstest.PendingRequest) {
			r.RespondWith(200, []int64{serverTimeMS})
		},
	})

	client, err := ably.NewHTTPClient(
		ably.WithKey("app.key:secret"),
		ably.WithHTTPClient(mock.Client()),
	)
	require.NoError(t, err)

	result, err := client.Time(context.Background())
	require.NoError(t, err)

	assert.Equal(t, serverTimeMS, result.UnixMilli())

	captured := mock.Requests()
	require.Len(t, captured, 1)
	assert.Equal(t, "GET", captured[0].Method)
	assert.Equal(t, "/time", captured[0].Path)
}

// UTS: rest/unit/RSC16/request-format-get-time-1
func TestUTS_RSC16_TimeRequestFormat(t *testing.T) {
	mock := utstest.NewMockHTTPClient(utstest.MockHTTPConfig{
		OnConnectionAttempt: func(c *utstest.PendingConnection) { c.RespondWithSuccess() },
		OnRequest: func(r *utstest.PendingRequest) {
			r.RespondWith(200, []int64{serverTimeMS})
		},
	})

	client, err := ably.NewHTTPClient(
		ably.WithKey("app.key:secret"),
		ably.WithHTTPClient(mock.Client()),
	)
	require.NoError(t, err)

	_, err = client.Time(context.Background())
	require.NoError(t, err)

	captured := mock.Requests()
	require.Len(t, captured, 1)
	req := captured[0]

	assert.Equal(t, "GET", req.Method)
	assert.Equal(t, "/time", req.Path)

	assert.True(t, req.HasHeader("X-Ably-Version"), "X-Ably-Version header must be present")
	assert.True(t, req.HasHeader("Ably-Agent"), "Ably-Agent header must be present")
}

// UTS: rest/unit/RSC16/no-auth-required-2
func TestUTS_RSC16_TimeDoesNotRequireAuth(t *testing.T) {
	mock := utstest.NewMockHTTPClient(utstest.MockHTTPConfig{
		OnConnectionAttempt: func(c *utstest.PendingConnection) { c.RespondWithSuccess() },
		OnRequest: func(r *utstest.PendingRequest) {
			r.RespondWith(200, []int64{serverTimeMS})
		},
	})

	// The client has credentials, but time() must not use them.
	client, err := ably.NewHTTPClient(
		ably.WithKey("app.key:secret"),
		ably.WithHTTPClient(mock.Client()),
	)
	require.NoError(t, err)

	_, err = client.Time(context.Background())
	require.NoError(t, err)

	captured := mock.Requests()
	require.Len(t, captured, 1)
	assert.False(t, captured[0].HasHeader("Authorization"),
		"time() must not send credentials")
}

// UTS: rest/unit/RSC16/works-without-tls-3
func TestUTS_RSC16_TimeWorksWithoutTLS(t *testing.T) {
	mock := utstest.NewMockHTTPClient(utstest.MockHTTPConfig{
		OnConnectionAttempt: func(c *utstest.PendingConnection) { c.RespondWithSuccess() },
		OnRequest: func(r *utstest.PendingRequest) {
			r.RespondWith(200, []int64{serverTimeMS})
		},
	})

	// Token auth avoids the RSC18 restriction on basic auth over non-TLS;
	// time() is unauthenticated, so it must work regardless.
	client, err := ably.NewHTTPClient(
		ably.WithKey("app.key:secret"),
		ably.WithTLS(false),
		ably.WithUseTokenAuth(true),
		ably.WithHTTPClient(mock.Client()),
	)
	require.NoError(t, err)

	_, err = client.Time(context.Background())
	require.NoError(t, err)

	captured := mock.Requests()
	require.Len(t, captured, 1)
	assert.Equal(t, "http", captured[0].URL.Scheme)
	assert.False(t, captured[0].HasHeader("Authorization"),
		"time() must not send credentials")
}

// UTS: rest/unit/RSC16/error-propagated-4
func TestUTS_RSC16_TimeErrorPropagated(t *testing.T) {
	mock := utstest.NewMockHTTPClient(utstest.MockHTTPConfig{
		OnConnectionAttempt: func(c *utstest.PendingConnection) { c.RespondWithSuccess() },
		OnRequest: func(r *utstest.PendingRequest) {
			r.RespondWith(500, map[string]any{
				"error": map[string]any{
					"message":    "Internal server error",
					"code":       50000,
					"statusCode": 500,
				},
			})
		},
	})

	client, err := ably.NewHTTPClient(
		ably.WithKey("app.key:secret"),
		ably.WithHTTPClient(mock.Client()),
	)
	require.NoError(t, err)

	_, err = client.Time(context.Background())
	require.Error(t, err)

	var errInfo *ably.ErrorInfo
	require.ErrorAs(t, err, &errInfo)
	assert.Equal(t, 500, errInfo.StatusCode)
	assert.Equal(t, ably.ErrorCode(50000), errInfo.Code)
}

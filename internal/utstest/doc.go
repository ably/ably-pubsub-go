// Package utstest is the harness for tests derived from the Universal Test
// Specifications (UTS) at github.com/ably/specification, under uts/.
//
// It holds the parts of the harness that do not depend on the SDK's internal
// types:
//
//   - [Clock], the fake clock behind the specs' enable_fake_timers() and
//     ADVANCE_TIME(ms).
//   - [MockHTTPClient], implementing uts/rest/unit/helpers/mock_http.md.
//   - [Stream], the append-only sequence the mocks record traffic in.
//   - [MarshalMsgpack] and [UnmarshalMsgpack], a MessagePack codec that is
//     independent of the SDK's.
//
// The mock WebSocket (uts/realtime/unit/helpers/mock_websocket.md) and the
// protocol message builders live with the derived tests in package ably_test,
// in internal/ably. They implement and build the SDK's unexported transport
// types, which only that package's test binary can reach.
package utstest

# UTS-derived tests

The tests in `uts_*_test.go` are derived from the Universal Test Specifications
(UTS) in [ably/specification](https://github.com/ably/specification/tree/main/uts).
Each spec describes tests in language-neutral pseudocode, and the tests here
translate them to Go. The specification's
[writing-derived-tests.md](https://github.com/ably/specification/blob/main/uts/docs/writing-derived-tests.md)
describes the translation process.

## Where things are

| What | Where |
|---|---|
| Fake clock, mock HTTP client, `Stream`, independent msgpack codec | `internal/utstest` |
| Mock WebSocket | `internal/ably/uts_mock_websocket_test.go` |
| Protocol message templates | `internal/ably/uts_protocol_test.go` |
| Realtime client and state helpers | `internal/ably/uts_realtime_test.go` |
| Derived tests | `internal/ably/uts_<rest or realtime>_<spec>_test.go` |
| Deviations register | `internal/ably/uts_deviations.md` |

The mock WebSocket and the derived tests are in package `ably_test`, not
`internal/utstest`, because the transport seam they use, `ably.WithDial`, passes
types only this package's test binary can name.

## Writing a derived test

- Name the file after the spec, for example `uts_realtime_auto_connect_test.go`
  for `uts/realtime/unit/connection/auto_connect_test.md`, and name the spec in a
  comment at the top of the file.
- Name each test `TestUTS_<spec point>_<what it tests>`, and put the spec's test
  ID in a comment above it, for example `// UTS: realtime/unit/RTN3/auto-connect-true-0`.
- Build protocol messages with the `build*` templates rather than filling in
  `ably.ProtocolMessage` fields, so the tests depend on the public API and the
  harness.
- Build realtime clients with `utsRealtimeOptions`, which installs the mock
  WebSocket and the fake clock.
- Tests run with `-race`, so a derived test must pass under the race detector.

### Time

The fake clock does not move by itself, and two rules make tests that use it
reliable:

- **Wait for a timer before advancing past it.** An advance made before the SDK
  arms its timer does nothing, and the timer is then armed relative to the new
  time and never fires. The test hangs until it times out, and passes or fails
  depending on scheduling. Wait for the timer by name first:

  ```go
  require.NoError(t, clock.WaitForTimer(ctx, ably.TimerConnectionRetry))
  clock.Advance(retryTimeout)
  ```

  Each timer the SDK arms has a name, listed in `timers.go`.

- **Never assert straight after an advance.** In the JavaScript the pseudocode is
  written against, advancing the clock runs the SDK's reaction before it returns.
  In Go the SDK runs on its own goroutines, so an advance only delivers the
  timers. Wait, with a bound, for something a caller can observe, such as a state
  change or a message reaching the mock. Record states with
  `recordConnectionStates` before the advance, so that a state the connection
  passes through quickly is not missed.

## Deviations

When a derived test fails, the spec, the translation or the SDK is wrong.
`uts_deviations.md` records what was found and what was done about it.

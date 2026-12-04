# UTS deviations register

What translating the Universal Test Specifications into the tests in
`uts_*_test.go` has found. See `UTS.md` for how the tests are organised.

Each entry belongs to one of these sections:

- **UTS spec errors.** The UTS spec contradicts the features spec or itself. The
  fix belongs in ably/specification.
- **SDK deviations.** The spec and the translation are right, and the SDK does
  not comply. The test asserts what the spec requires, and is skipped unless the
  `RUN_DEVIATIONS` environment variable is set, so that it can be reproduced
  until the SDK is fixed.
- **Fixed by translation.** The derived test failed because the SDK was wrong,
  and the same change fixed the SDK. Nothing is outstanding, but the entry shows
  what the spec caught.
- **Not applicable to this SDK.** The spec offers alternatives and this SDK takes
  the other one, or the spec depends on something Go cannot do.
- **Findings outside spec coverage.** A bug or gap noticed while translating
  that no spec catches yet. These are recorded so the spec can be strengthened.

A derived test that reaches the same behaviour through a differently shaped API
is ordinary translation. It is explained in the test, not recorded here.

## UTS spec errors

None.

## SDK deviations

None.

## Fixed by translation

None.

## Not applicable to this SDK

None.

## Findings outside spec coverage

### RSC16: `HTTPClient.Time` drops the milliseconds of the server time

**Found while translating:** `uts/rest/unit/time.md`

`HTTPClient.Time` converts the server's timestamp with
`time.Unix(times[0]/1000, times[0]%1000)`. The second argument of `time.Unix` is
nanoseconds, but `times[0]%1000` is milliseconds, so a server time of
`1704067200123` becomes `1704067200.000000123` and the 123ms are lost.

The spec does not catch it. Every test in `time.md` uses `1704067200000`, a whole
second, so there is nothing to drop. The spec should use a server time with
milliseconds, such as `1704067200123`.

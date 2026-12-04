package utstest

import (
	"os"
	"testing"
)

// SkipUnlessDeviations skips a derived test for a known SDK deviation unless
// the RUN_DEVIATIONS environment variable is set. Such a test asserts what the
// spec requires, which the SDK does not yet do, so it would otherwise fail every
// run. Record the deviation in internal/ably/uts_deviations.md, and delete the
// call once the SDK is fixed.
func SkipUnlessDeviations(t *testing.T) {
	t.Helper()
	if os.Getenv("RUN_DEVIATIONS") == "" {
		t.Skip("known deviation from the spec, see internal/ably/uts_deviations.md; set RUN_DEVIATIONS=1 to run")
	}
}

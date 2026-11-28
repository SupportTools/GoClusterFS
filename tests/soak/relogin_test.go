//go:build linux

package main

import (
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/fence"
)

// Every relogin costs a node its key, and a second loss within fence.RekeyWindow stops it, so a relogin that close to
// one the mount survived must stop it, one past the window must not, and near the window's end either passes.
func TestReloginMayStopOnlyNearAnEarlierSurvivedRelogin(t *testing.T) {
	start := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return start.Add(-d) }
	for _, c := range []struct {
		name                  string
		survived              time.Time
		wantSurvive, wantStop bool
	}{
		{"no relogin since the mount", time.Time{}, true, false},
		{"8 minutes after one", ago(8 * time.Minute), false, true},
		{"just before the slack", ago(fence.RekeyWindow - rekeySlack - time.Second), false, true},
		{"at the slack's start", ago(fence.RekeyWindow - rekeySlack), true, true},
		{"at the window's end", ago(fence.RekeyWindow), true, true},
		{"at the slack's end", ago(fence.RekeyWindow + rekeySlack), true, true},
		{"past the window and its slack", ago(fence.RekeyWindow + rekeySlack + time.Second), true, false},
	} {
		survive, stop := reloginMay(c.survived, start)
		if survive != c.wantSurvive || stop != c.wantStop {
			t.Errorf("%s: reloginMay = (survive %v, stop %v), want (%v, %v)", c.name, survive, stop, c.wantSurvive, c.wantStop)
		}
	}
}

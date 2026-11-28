//go:build linux

package main

import (
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/fence"
)

// A node stops on a second loss of its key within fence.RekeyWindow, so only a relogin that close to one the mount ran
// through may stop it.
func TestRekeyStopNeedsAnEarlierSurvivedRelogin(t *testing.T) {
	start := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name     string
		survived time.Time
		want     bool
	}{
		{"no relogin since the mount", time.Time{}, false},
		{"8 minutes after one", start.Add(-8 * time.Minute), true},
		{"just past the window, within the slack", start.Add(-fence.RekeyWindow - rekeySlack), true},
		{"past the window and the slack", start.Add(-fence.RekeyWindow - rekeySlack - time.Second), false},
	} {
		if got := rekeyStop(c.survived, start); got != c.want {
			t.Errorf("%s: rekeyStop = %v, want %v", c.name, got, c.want)
		}
	}
}

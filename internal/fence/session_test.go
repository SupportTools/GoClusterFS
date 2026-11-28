package fence

import (
	"errors"
	"testing"
)

// After an iSCSI logout and login, LIO keeps a node's key under the old session, takes the new session's writes and
// refuses its preempts. Preempt says the session lost the key, not that the node is fenced, whether the victim's key
// is still listed or gone.
func TestPreemptFromASessionWithoutTheKeySaysSo(t *testing.T) {
	target := NewLIOTarget()
	survivor := target.Node("s/1", NodeKey([16]byte{1}))
	victim := target.Node("v/1", NodeKey([16]byte{2}))
	third := target.Node("t/1", NodeKey([16]byte{3}))
	for _, pr := range []*PR{victim, survivor, third} {
		if err := pr.Register(); err != nil {
			t.Fatal(err)
		}
	}
	if err := victim.Reserve(); err != nil {
		t.Fatal(err)
	}
	target.Relogin("s/1")
	if !target.MayWrite("s/1") {
		t.Fatal("the fake stopped taking the survivor's writes after its relogin, which LIO does not")
	}

	err := survivor.Preempt(victim.Key())
	if !errors.Is(err, ErrSessionUnregistered) || !errors.Is(err, ErrNotPreempted) || errors.Is(err, ErrFenced) {
		t.Errorf("preempt of a listed victim from the new session = %v; want ErrNotPreempted and ErrSessionUnregistered, not ErrFenced", err)
	}
	if err := third.Preempt(victim.Key()); err != nil {
		t.Fatal(err)
	}
	err = survivor.Preempt(victim.Key())
	if !errors.Is(err, ErrSessionUnregistered) || errors.Is(err, ErrNotPreempted) || errors.Is(err, ErrFenced) {
		t.Errorf("preempt of a victim already gone, from the new session = %v; want ErrSessionUnregistered alone", err)
	}
}

// SessionLost finds a map path that logged out and in, and asks each path on its own: the path that kept its session
// keeps its key, which a register through the map would drop from every path.
func TestSessionLostAsksEachPath(t *testing.T) {
	target := NewLIOTarget()
	node := target.MultipathNode("n", 2, NodeKey([16]byte{1}))
	if err := node.Register(); err != nil {
		t.Fatal(err)
	}
	if lost, err := node.SessionLost(); err != nil || lost {
		t.Fatalf("SessionLost with both paths registered = %v, %v; want false", lost, err)
	}
	target.Relogin("n#1")
	if lost, err := node.SessionLost(); err != nil || !lost {
		t.Errorf("SessionLost after path 1 logged in again = %v, %v; want true", lost, err)
	}
	target.mu.Lock()
	_, kept := target.keys["n#0"]
	target.mu.Unlock()
	if !kept {
		t.Error("path 0, which kept its session, lost its key to the check")
	}
}

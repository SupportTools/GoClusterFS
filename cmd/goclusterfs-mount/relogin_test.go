package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/fence"
	"github.com/supporttools/GoClusterFS/internal/node"
	"github.com/supporttools/GoClusterFS/internal/storage"
)

func openReloginDevice(t *testing.T) *storage.Device {
	t.Helper()
	dev := openReloginDeviceUnclosed(t)
	t.Cleanup(func() { _ = dev.Close() })
	return dev
}

// openReloginDeviceUnclosed leaves the close to the test, which skips it after a deadlock that would hang the close.
func openReloginDeviceUnclosed(t *testing.T) *storage.Device {
	t.Helper()
	dir := os.Getenv("GOCLUSTERFS_TEST_DIR")
	if dir == "" {
		dir = t.TempDir()
	}
	path := filepath.Join(dir, fmt.Sprintf("relogin-%d.img", time.Now().UnixNano()))
	if err := os.WriteFile(path, make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	dev, err := storage.Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	return dev
}

// reloginWorld is a survivor and a victim registered on target, and the survivor's device, which the target refuses
// writes from as it refuses them from the survivor's session. The survivor's rekey is #271's Rekeyer, with a recent
// heartbeat and a slot no peer marked.
type reloginWorld struct {
	target           *fence.Target
	survivor, victim *fence.PR
	dev              *storage.Device
	restores, fenced atomic.Int32
}

func newReloginWorld(t *testing.T, target *fence.Target, survivorSession, victimSession string) *reloginWorld {
	t.Helper()
	w := &reloginWorld{
		target:   target,
		survivor: target.Node(survivorSession, fence.NodeKey([16]byte{1})),
		victim:   target.Node(victimSession, fence.NodeKey([16]byte{2})),
		dev:      openReloginDevice(t),
	}
	for _, pr := range []*fence.PR{w.victim, w.survivor} {
		if err := pr.Register(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.victim.Reserve(); err != nil {
		t.Fatal(err)
	}
	w.dev.SetWriteFault(func(int64) error {
		if !target.MayWrite(survivorSession) {
			return syscall.EBADE
		}
		return nil
	})
	k := &fence.Rekeyer{
		PR:           w.survivor,
		HoldWrites:   w.dev.HoldWrites,
		HeartbeatAge: func() time.Duration { return time.Second },
		SlotLive:     func() error { return nil },
		StallLimit:   node.StallLimit,
		Restored:     func(time.Duration) { w.restores.Add(1) },
	}
	w.dev.SetRekey(k.Rekey)
	w.dev.SetFencedHandler(func(error) { w.fenced.Add(1) })
	return w
}

func (w *reloginWorld) write() error {
	_, err := w.dev.WriteAt(storage.NewAlignedBuffer(storage.SectorSize).Bytes(), 0)
	return err
}

// On LIO a node that survived an iSCSI logout and login keeps writing, and the session check registers its key on
// the new session, so the node can revoke a dead peer.
func TestSessionCheckLetsAReloginSurvivorRevokeADeadPeer(t *testing.T) {
	w := newReloginWorld(t, fence.NewLIOTarget(), "s/1", "v/1")
	w.target.Relogin("s/1")
	if err := w.write(); err != nil {
		t.Fatalf("write after the relogin: %v; LIO takes it", err)
	}
	if stopped, err := checkSession(w.survivor, w.dev); stopped || err != nil {
		t.Fatalf("checkSession = stopped %v, %v", stopped, err)
	}
	if w.restores.Load() != 1 {
		t.Fatalf("%d re-registers after the session check, want 1", w.restores.Load())
	}
	if err := preempt(w.dev, w.survivor, w.victim.Key()); err != nil {
		t.Fatalf("the survivor's preempt: %v", err)
	}
	if w.target.MayWrite("v/1") || w.restores.Load() != 1 || w.fenced.Load() != 0 {
		t.Errorf("victim writes %v, re-registers %d, fenced %d; want the victim shut out by one re-register",
			w.target.MayWrite("v/1"), w.restores.Load(), w.fenced.Load())
	}
}

// A relogin that comes after the last session check is found by the preempt itself, which registers the key and
// preempts once more.
func TestPreemptRegistersAReloginSurvivorAndRevokes(t *testing.T) {
	w := newReloginWorld(t, fence.NewLIOTarget(), "s/1", "v/1")
	w.target.Relogin("s/1")
	if err := preempt(w.dev, w.survivor, w.victim.Key()); err != nil {
		t.Fatalf("the survivor's preempt: %v", err)
	}
	if w.target.MayWrite("v/1") || w.restores.Load() != 1 || w.fenced.Load() != 0 {
		t.Errorf("victim writes %v, re-registers %d, fenced %d; want the victim shut out by one re-register",
			w.target.MayWrite("v/1"), w.restores.Load(), w.fenced.Load())
	}
}

// A target that checks writes per session refuses the relogged session's writes, so a write and the session check
// can find the same loss. They restore it once: a second rekey inside RekeyWindow would stop the node.
func TestOneReloginIsOneLoss(t *testing.T) {
	t.Run("write first", func(t *testing.T) {
		w := newReloginWorld(t, fence.NewTarget(), "s", "v")
		w.target.Relogin("s")
		gen := w.dev.RekeyGen()
		if err := w.write(); err != nil {
			t.Fatalf("write after the relogin: %v", err)
		}
		if err := w.dev.Rekey(gen, fence.ErrSessionUnregistered); err != nil {
			t.Errorf("the session check's rekey of the same loss: %v", err)
		}
		if w.restores.Load() != 1 || w.fenced.Load() != 0 {
			t.Errorf("re-registers %d, fenced %d; want one re-register and no stop", w.restores.Load(), w.fenced.Load())
		}
	})
	t.Run("together", func(t *testing.T) {
		w := newReloginWorld(t, fence.NewTarget(), "s", "v")
		w.target.Relogin("s")
		var wg sync.WaitGroup
		errs := make(chan error, 9)
		for range 8 {
			wg.Go(func() { errs <- w.write() })
		}
		wg.Go(func() {
			if stopped, err := checkSession(w.survivor, w.dev); stopped || err != nil {
				errs <- fmt.Errorf("checkSession = stopped %v, %v", stopped, err)
			}
		})
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Error(err)
			}
		}
		if w.restores.Load() != 1 || w.fenced.Load() != 0 {
			t.Errorf("re-registers %d, fenced %d; want one re-register and no stop", w.restores.Load(), w.fenced.Load())
		}
	})
}

type refusingOnce struct {
	calls  int
	during func()
}

func (r *refusingOnce) Preempt(uint64) error {
	r.calls++
	if r.calls == 1 {
		r.during()
		return fmt.Errorf("%w: refused", fence.ErrSessionUnregistered)
	}
	return nil
}

// The rekey holds writes, and a write in flight waits for the quiesce around the preempt, so preempt rekeys only after
// the quiesce ends.
func TestPreemptRekeysOutsideTheQuiesce(t *testing.T) {
	dev := openReloginDeviceUnclosed(t)
	dev.SetRekey(func() error { return dev.HoldWrites(func() error { return nil }) })
	wrote := make(chan error, 1)
	pr := &refusingOnce{during: func() {
		go func() {
			_, err := dev.WriteAt(storage.NewAlignedBuffer(storage.SectorSize).Bytes(), 0)
			wrote <- err
		}()
		time.Sleep(50 * time.Millisecond)
	}}
	done := make(chan error, 1)
	go func() { done <- preempt(dev, pr, 2) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("preempt: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("preempt with a write in flight did not return in 10s: the rekey waits for the write, which waits for the quiesce")
	}
	if err := <-wrote; err != nil {
		t.Errorf("the write in flight: %v", err)
	}
	if pr.calls != 2 {
		t.Errorf("%d preempts, want the refused one and one more", pr.calls)
	}
	_ = dev.Close()
}

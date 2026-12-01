package goclusterfs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/journal"
	"github.com/supporttools/GoClusterFS/internal/lock"
	"github.com/supporttools/GoClusterFS/internal/reserve"
	"github.com/supporttools/GoClusterFS/internal/superblock"
)

// deadNodeView is the registry as peers see it after dead's node died: its slot is failing until replayed is set,
// then empty. Every other slot is alive.
func deadNodeView(dead int, replayed *atomic.Bool) lock.OwnerView {
	return func(slot int, _ bool) ([16]byte, lock.OwnerState) {
		var id [16]byte
		copy(id[:], "fscknode12345678")
		id[15] = byte(slot)
		switch {
		case slot != dead:
			return id, lock.OwnerAlive
		case replayed.Load():
			return [16]byte{}, lock.OwnerReleased
		}
		return id, lock.OwnerFailing
	}
}

// peerAlloc starts an allocation of n blocks on a peer of the dead node and returns where its result arrives.
func peerAlloc(t *testing.T, path string, dead int, replayed *atomic.Bool, n int) <-chan []uint64 {
	t.Helper()
	peer := openFormattedFS(t, path)
	peer.lockMgr.SetOwnerView(deadNodeView(dead, replayed))
	got := make(chan []uint64, 1)
	go func() {
		blocks, err := peer.bitmapMgr.Alloc(context.Background(), n)
		if err != nil {
			t.Errorf("peer allocation: %v", err)
		}
		got <- blocks
	}()
	return got
}

func expectWaiting(t *testing.T, got <-chan []uint64, while string) {
	t.Helper()
	select {
	case blocks := <-got:
		t.Fatalf("a peer allocated %v %s", blocks, while)
	case <-time.After(300 * time.Millisecond):
	}
}

func expectPeerAllocated(t *testing.T, got <-chan []uint64) []uint64 {
	t.Helper()
	select {
	case blocks := <-got:
		return blocks
	case <-time.After(10 * time.Second):
		t.Fatal("the peer allocation still waits after the dead node's replay")
		return nil
	}
}

// failingEnd fails every record end once armed, and every bitmap write from then on. Lock writes still work, so a
// return that released the bitmap lock would show.
type failingEnd struct {
	*journal.Journal
	fsys  *FS
	armed atomic.Bool
}

func (j *failingEnd) CompleteIntentDurable(seq uint64) error {
	if !j.armed.Load() {
		return j.Journal.CompleteIntentDurable(seq)
	}
	sb, err := superblock.Read(j.fsys.dev)
	if err != nil {
		return err
	}
	j.fsys.dev.SetWriteFault(func(off int64) error {
		if uint64(off) >= sb.BlockBitmapOffset && uint64(off) < sb.BlockBitmapOffset+sb.BlockBitmapSize {
			return syscall.EIO
		}
		return nil
	})
	return errors.New("journal write failed")
}

// A return that frees its blocks, then fails to end the record and to mark the blocks allocated again, stops the node
// with the bitmap lock held. No peer allocates until the node's replay, which leaves nothing leaked.
func TestReturnThatCannotBeUndoneHaltsHoldingTheBitmapLock(t *testing.T) {
	fsys, path, offset, size := journaledFS(t)
	j := &failingEnd{Journal: fsys.journal, fsys: fsys}
	res := reserve.New(reserve.Config{Size: 8, Idle: time.Hour}, fsys.bitmapMgr, j, fsys.extentMgr.ReleaseBlocks, func() int { return 1 })
	var halted error
	res.SetHalt(func(err error) { halted = err })
	fsys.bitmapMgr.SetNoSpaceWait(res)
	fsys.SetReserve(res)
	data := pattern(1, 4096)
	writeAt(t, createFile(t, fsys, "f"), data, 0)
	if res.Stats().Blocks == 0 {
		t.Fatal("the write left nothing in reserve")
	}

	j.armed.Store(true)
	res.ReturnAll(context.Background())
	if halted == nil {
		t.Fatal("the node kept running after a return it could neither finish nor undo")
	}
	time.Sleep(20 * lock.CacheGrace)
	fsys.dev.SetWriteFault(func(int64) error { return syscall.EIO })
	fsys.snapshotWkr.Stop()

	dead := int(fsys.nodeUUID[15])
	var replayed atomic.Bool
	got := peerAlloc(t, path, dead, &replayed, 1)
	expectWaiting(t, got, "while the halted node holds the bitmap lock")

	replayer := openFormattedFS(t, path)
	replayer.lockMgr.SetOwnerView(deadNodeView(dead, &replayed))
	replayCrashedJournal(t, replayer, offset, size)
	replayed.Store(true)
	peerBlocks := expectPeerAllocated(t, got)

	if err := replayer.bitmapMgr.FreeBatch(context.Background(), peerBlocks); err != nil {
		t.Fatal(err)
	}
	checkFile(t, lookupFile(t, replayer, "f"), data)
	expectNoLeaks(t, replayer)
	expectCleanFsck(t, replayer)
}

// No peer allocates between a replay's free of a dead node's unused reserve and the completion of its reserve record:
// the dead node's bitmap claim, cached after an allocation and still on disk, keeps peers out until the replay ends,
// and without one the replay's own hold of the bitmap lock does.
func TestPeerCannotAllocateBetweenReplayFreeAndCompletion(t *testing.T) {
	for _, cached := range []bool{true, false} {
		t.Run(fmt.Sprintf("claim_on_disk=%v", cached), func(t *testing.T) { peerKeptOutOfReplayFree(t, cached) })
	}
}

func peerKeptOutOfReplayFree(t *testing.T, cached bool) {
	fsys, path, offset, size := journaledFS(t)
	ctx := context.Background()
	sb, err := superblock.Read(fsys.dev)
	if err != nil {
		t.Fatal(err)
	}
	inLocks := func(off int64) bool {
		return uint64(off) >= sb.LockBitmapOffset && uint64(off) < sb.LockBitmapOffset+sb.LockBitmapSize
	}
	// The claim stays cached for lock.CacheGrace after Alloc; refusing lock writes from then on keeps it on disk.
	var allocating atomic.Bool
	allocating.Store(true)
	fsys.dev.SetWriteGate(func(off int64) error {
		if cached && inLocks(off) && !allocating.Load() {
			return syscall.EIO
		}
		return nil
	})
	reserved, err := fsys.bitmapMgr.Alloc(ctx, 3)
	allocating.Store(false)
	if err != nil {
		t.Fatal(err)
	}
	txn := fsys.journal.Begin()
	if err := txn.LogBlockReserve(reserved); err != nil {
		t.Fatal(err)
	}
	if _, err := fsys.journal.Commit(txn); err != nil {
		t.Fatal(err)
	}
	if !cached {
		time.Sleep(20 * lock.CacheGrace)
	}
	fsys.dev.SetWriteFault(func(int64) error { return syscall.EIO })
	fsys.snapshotWkr.Stop()

	dead := int(fsys.nodeUUID[15])
	var replayed atomic.Bool
	var got <-chan []uint64
	if cached {
		got = peerAlloc(t, path, dead, &replayed, 1)
		expectWaiting(t, got, "while the dead node's cached bitmap claim is on disk")
	}

	replayer := openFormattedFS(t, path)
	replayer.lockMgr.SetOwnerView(deadNodeView(dead, &replayed))
	region, err := journal.OpenRegionForRecovery(replayer.dev, offset, size)
	if err != nil {
		t.Fatal(err)
	}
	adopted, err := replayer.lockMgr.AdoptOwner(fsys.nodeUUID, dead)
	if err != nil {
		t.Fatal(err)
	}
	rctx := &journal.RecoveryContext{Dev: replayer.dev, InodeTbl: replayer.inodeTbl, BitmapMgr: replayer.bitmapMgr,
		DirMgr: replayer.dirMgr, ExtentMgr: replayer.extentMgr}
	free := rctx.ReleaseReserved(lock.ForReplay(ctx))
	inspector := openFormattedFS(t, path)
	release := func(blocks []uint64, complete func() error) error {
		return free(blocks, func() error {
			for _, b := range reserved {
				if allocated(t, inspector, b) {
					t.Errorf("reserved block %d still allocated when the replay completes its record", b)
				}
			}
			if got == nil {
				got = peerAlloc(t, path, dead, &replayed, 1)
			}
			expectWaiting(t, got, "between the replay's free and its completion record")
			return complete()
		})
	}
	if _, err := journal.RecoverReleasing(region, journal.CreateTxnRecoveryHandler(rctx), nil, release); err != nil {
		t.Fatal(err)
	}
	_ = region.Close()
	if err := replayer.lockMgr.ReleaseAdopted(adopted); err != nil {
		t.Fatal(err)
	}
	replayed.Store(true)
	peerBlocks := expectPeerAllocated(t, got)

	replayCrashedJournal(t, replayer, offset, size)
	for _, b := range peerBlocks {
		if !allocated(t, replayer, b) {
			t.Errorf("block %d the peer allocated was freed again", b)
		}
	}
	if err := replayer.bitmapMgr.FreeBatch(ctx, peerBlocks); err != nil {
		t.Fatal(err)
	}
	expectCleanFsck(t, replayer)
}

// A replay stops after moving the head past the reserve record, as a lost lease or a crash of the replaying node
// would. It already freed the unused reserve and completed its record, so the next replay frees nothing again and
// nothing leaks.
func TestReplayStoppedBeforeResetLeaksNoReserve(t *testing.T) {
	path, offset, size, used, unused := crashWithReserve(t)
	other := openFormattedFS(t, path)

	region, err := journal.OpenRegionForRecovery(other.dev, offset, size)
	if err != nil {
		t.Fatal(err)
	}
	txns, _, err := journal.DryRunRecover(region)
	if err != nil {
		t.Fatal(err)
	}
	crashed := region.Superblock().NodeUUID
	adopted, err := other.lockMgr.AdoptOwner(crashed, int(crashed[15]))
	if err != nil {
		t.Fatal(err)
	}
	rctx := &journal.RecoveryContext{Dev: other.dev, InodeTbl: other.inodeTbl, BitmapMgr: other.bitmapMgr,
		DirMgr: other.dirMgr, ExtentMgr: other.extentMgr}
	checks := 0
	leaseLostBeforeReset := func() error {
		if checks++; checks > len(txns)+1 {
			return errors.New("lease lost")
		}
		return nil
	}
	if _, err := journal.RecoverReleasing(region, journal.CreateTxnRecoveryHandler(rctx), leaseLostBeforeReset,
		rctx.ReleaseReserved(lock.ForReplay(context.Background()))); err == nil {
		t.Fatal("the first replay finished; want it stopped before the reset")
	}
	_ = region.Close()
	if err := other.lockMgr.ReleaseAdopted(adopted); err != nil {
		t.Fatal(err)
	}
	taken, err := other.bitmapMgr.Alloc(context.Background(), len(unused))
	if err != nil {
		t.Fatal(err)
	}

	replayCrashedJournal(t, other, offset, size)
	for _, b := range append(slices.Clone(taken), used) {
		if !allocated(t, other, b) {
			t.Errorf("block %d was freed by the second replay", b)
		}
	}
	if err := other.bitmapMgr.FreeBatch(context.Background(), taken); err != nil {
		t.Fatal(err)
	}
	expectCleanFsck(t, other)
}

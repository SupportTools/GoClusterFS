package goclusterfs

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/journal"
	"github.com/supporttools/GoClusterFS/internal/lock"
	"github.com/supporttools/GoClusterFS/internal/node"
	"github.com/supporttools/GoClusterFS/internal/superblock"
)

// replayerDeathView is the registry after dead's node died and the node in slot replayer started its replay: dead's
// slot fails until deadReplayed, the replayer's from replayerDied until replayerReplayed. Other slots are alive.
func replayerDeathView(dead, replayer int, replayerDied, replayerReplayed, deadReplayed *atomic.Bool) lock.OwnerView {
	return func(slot int, _ bool) ([16]byte, lock.OwnerState) {
		var id [16]byte
		copy(id[:], "fscknode12345678")
		id[15] = byte(slot)
		switch {
		case slot == dead && deadReplayed.Load(), slot == replayer && replayerReplayed.Load():
			return [16]byte{}, lock.OwnerReleased
		case slot == dead, slot == replayer && replayerDied.Load():
			return id, lock.OwnerFailing
		}
		return id, lock.OwnerAlive
	}
}

// A peer's replay frees a dead node's unused reserve, then dies before the completion record lands: the blocks are
// free on disk and the reserve record still pending. The replayer's own bitmap claim goes once its own journal is
// replayed, which may come first; no peer may allocate those blocks until the dead node's journal is replayed again,
// or that replay frees them while in use.
func TestReplayerDeathBetweenFreeAndCompletionKeepsPeersOut(t *testing.T) {
	fsys, path, offset, size := journaledFS(t)
	ctx := context.Background()
	reserved, err := fsys.bitmapMgr.Alloc(ctx, 3)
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
	time.Sleep(20 * lock.CacheGrace)
	fsys.dev.SetWriteFault(func(int64) error { return syscall.EIO })
	fsys.snapshotWkr.Stop()

	dead := int(fsys.nodeUUID[15])
	replayer := openFormattedFS(t, path)
	var replayerDied, replayerReplayed, deadReplayed atomic.Bool
	view := replayerDeathView(dead, int(replayer.nodeUUID[15]), &replayerDied, &replayerReplayed, &deadReplayed)
	replayer.lockMgr.SetOwnerView(view)
	sb, err := superblock.Read(fsys.dev)
	if err != nil {
		t.Fatal(err)
	}
	var freed, died atomic.Bool
	replayer.dev.SetWriteFault(func(off int64) error {
		at := uint64(off)
		switch {
		case died.Load():
			return syscall.EIO
		case at >= sb.BlockBitmapOffset && at < sb.BlockBitmapOffset+sb.BlockBitmapSize:
			freed.Store(true)
		case freed.Load() && at >= offset && at < offset+size:
			died.Store(true)
			replayerDied.Store(true)
			return syscall.EIO
		}
		return nil
	})
	adopted, err := replayer.lockMgr.AdoptOwner(fsys.nodeUUID, dead)
	if err != nil {
		t.Fatal(err)
	}
	rctx := &journal.RecoveryContext{Dev: replayer.dev, InodeTbl: replayer.inodeTbl, BitmapMgr: replayer.bitmapMgr,
		DirMgr: replayer.dirMgr, ExtentMgr: replayer.extentMgr, Halt: func(error) {}}
	info := &node.FailedNodeInfo{SlotIndex: dead, UUID: fsys.nodeUUID, JournalOffset: offset, JournalSize: size}
	if _, err := journal.ReplayJournal(lock.ForReplay(ctx), rctx, info); err == nil || !replayerDied.Load() {
		t.Fatalf("replay: %v, replayer died: %v; want it stopped by the failed completion write", err, replayerDied.Load())
	}
	replayer.lockMgr.ForgetAdopted(adopted)
	inspector := openFormattedFS(t, path)
	for _, b := range reserved {
		if allocated(t, inspector, b) {
			t.Fatalf("reserved block %d is still allocated; the replayer died before its free", b)
		}
	}

	peer := openFormattedFS(t, path)
	peer.lockMgr.SetOwnerView(view)
	got := make(chan []uint64, 1)
	go func() {
		blocks, err := peer.bitmapMgr.Alloc(context.Background(), len(reserved))
		if err != nil {
			t.Errorf("peer allocation: %v", err)
		}
		got <- blocks
	}()
	expectWaiting(t, got, "while the dead replayer's bitmap claim is on disk")
	replayerReplayed.Store(true)
	expectWaiting(t, got, "after the replayer's own journal was replayed, before the dead node's journal is replayed again")

	second := openFormattedFS(t, path)
	second.lockMgr.SetOwnerView(view)
	replayCrashedJournal(t, second, offset, size)
	deadReplayed.Store(true)
	peerBlocks := expectPeerAllocated(t, got)
	for _, b := range peerBlocks {
		if !allocated(t, second, b) {
			t.Errorf("block %d the peer allocated was freed by the dead node's second replay", b)
		}
	}
	if err := second.bitmapMgr.FreeBatch(ctx, peerBlocks); err != nil {
		t.Fatal(err)
	}
	expectCleanFsck(t, second)
}

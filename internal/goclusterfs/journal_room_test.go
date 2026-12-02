package goclusterfs

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/fsck"
	"github.com/supporttools/GoClusterFS/internal/journal"
	"github.com/supporttools/GoClusterFS/internal/lock"
	"github.com/supporttools/GoClusterFS/internal/reserve"
)

// fillJournal commits records it leaves open until the journal refuses another, and returns them.
func fillJournal(t *testing.T, j *journal.Journal) []uint64 {
	t.Helper()
	var open []uint64
	for n := uint64(1); ; n++ {
		txn := j.Begin()
		if err := txn.LogBlockUse([]uint64{n}); err != nil {
			t.Fatal(err)
		}
		seq, err := j.Commit(txn)
		if errors.Is(err, journal.ErrJournalFull) {
			j.Abort(txn)
			return open
		}
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, seq)
	}
}

// fillMovingHeadRoom is fillJournal for the room only records that let the head move may use.
func fillMovingHeadRoom(t *testing.T, j *journal.Journal) []uint64 {
	t.Helper()
	var open []uint64
	for n := uint64(1); ; n++ {
		txn := j.Begin()
		if err := txn.LogBlockUse([]uint64{n}); err != nil {
			t.Fatal(err)
		}
		seq, err := j.CommitMovingHead(txn)
		if errors.Is(err, journal.ErrJournalFull) {
			j.Abort(txn)
			return open
		}
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, seq)
	}
}

// A write that finds the journal full of open intents waits until they complete, then succeeds, instead of failing
// with EIO.
func TestWriteWaitsForJournalRoom(t *testing.T) {
	fsys, _, _, _ := journaledFS(t)
	f := createFile(t, fsys, "f")
	open := fillJournal(t, fsys.journal)
	wrote := make(chan syscall.Errno, 1)
	go func() {
		_, errno := f.Write(context.Background(), nil, pattern(1, 4096), 0)
		wrote <- errno
	}()
	select {
	case errno := <-wrote:
		t.Fatalf("a write into a journal full of open intents returned %v before any of them completed", errno)
	case <-time.After(300 * time.Millisecond):
	}
	for _, seq := range open {
		if err := fsys.journal.CompleteIntent(seq); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case errno := <-wrote:
		if errno != 0 {
			t.Fatalf("write after the open intents completed: %v", errno)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the write still waits 10s after every open intent completed")
	}
}

// A write that stops between allocation rounds, here for the bitmap lock another node holds, does not hold the
// journal head back with the records of its earlier rounds: the journal goes on taking records meanwhile.
func TestWriteBetweenRoundsDoesNotHoldTheJournalHead(t *testing.T) {
	nodeA, path, _, size := reserveFS(t)
	nodeB := openFormattedFS(t, path)
	resA := withReserve(t, nodeA, 8, time.Hour)
	f := createFile(t, nodeA, "f")
	writeAt(t, f, pattern(1, 4096), 0)
	expectRefills(t, resA)

	ctx := context.Background()
	if err := nodeB.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
		t.Fatal(err)
	}
	bs := int(nodeA.dataBlockSize())
	wrote := make(chan syscall.Errno, 1)
	go func() {
		_, errno := f.Write(ctx, nil, pattern(2, 16*bs), int64(bs))
		wrote <- errno
	}()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if ino, err := nodeA.inodeTbl.Read(f.inodeNum); err == nil && ino.AllocatedBlocks > 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the write mapped no reserve blocks in 10s")
		}
	}

	records := 2 * int(size/8192)
	for n := range records {
		admitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		a, err := nodeA.journal.Admit(admitCtx, 512)
		cancel()
		if err != nil {
			t.Fatalf("record %d of %d while the write waits between rounds: %v", n, records, err)
		}
		txn := nodeA.journal.Begin()
		if err := txn.LogBlockUse([]uint64{uint64(n)}); err != nil {
			t.Fatal(err)
		}
		seq, err := nodeA.journal.CommitAdmitted(a, txn)
		if err != nil {
			t.Fatal(err)
		}
		if err := nodeA.journal.CompleteIntent(seq); err != nil {
			t.Fatal(err)
		}
	}
	nodeB.release(lock.LockTypeBlockBitmap, 0, "bitmap")
	if errno := <-wrote; errno != 0 {
		t.Fatalf("the write after the bitmap lock was freed: %v", errno)
	}
}

// sparseClone formats an image of 8 KB blocks with a reserve, and clones a file of two-block runs and two-block holes,
// so a 1 MB write over the clone saves the block map at every shared run. It returns the clone and its contents.
func sparseClone(t *testing.T) (*FS, *reserve.Manager, *File, []byte) {
	t.Helper()
	const bs = 8 << 10
	fsys, _, _, _ := journaledImage(t, newFormattedImageAt(t, 2<<30, bs))
	res := withReserve(t, fsys, 1024, time.Hour)
	golden := createFile(t, fsys, "golden")
	for b := 0; b < 256; b += 4 {
		writeAt(t, golden, pattern(byte(b), 2*bs), int64(b*bs))
	}
	setxattr(t, golden, "user.clone", "/clone")
	return fsys, res, lookupFile(t, fsys, "clone"), readWhole(t, golden)
}

// A write over a sparse clone commits a record for its reserve blocks before every save of the block map, far more
// records than it set room aside for. Those records leave the write's largest room to its main record, so when the
// journal fills meanwhile, the write takes back what it had not saved and runs again from the bitmap under the same
// I/O lock, committing only its main record into that room, instead of failing with EIO. With the reserve run dry, a
// round can hold a bitmap block before a block from a refilled reserve; the write frees it before it runs again.
func TestWriteOutOfJournalRoomWritesAgainWithoutReserve(t *testing.T) {
	for _, c := range []struct {
		name    string
		reserve int // blocks the reserve holds when the write starts; 0 keeps them all
	}{{"reserve covers the write", 0}, {"reserve runs dry", 4}} {
		t.Run(c.name, func(t *testing.T) {
			fsys, res, clone, base := sparseClone(t)
			ctx := context.Background()
			data := pattern(9, 1<<20)

			// Renewing the reserve's oldest batch moves the journal head and frees room at a time the test cannot
			// choose. Renew it now, then stop the journal from asking for renewals.
			res.Refresh(ctx)
			fsys.journal.SetCheckpointHook(func() {})
			var open []uint64
			fill := func() {
				open = append(open, fillJournal(t, fsys.journal)...)
				if c.reserve > 0 {
					// A refill may use the room left for records that let the head move; with that full too, the
					// reserve gives the write only the blocks it holds.
					open = append(open, fillMovingHeadRoom(t, fsys.journal)...)
				}
			}
			completeOpen := func() {
				for _, seq := range open {
					if err := fsys.journal.CompleteIntent(seq); err != nil {
						t.Error(err)
					}
				}
				open = nil
			}

			var drained []uint64
			for c.reserve > 0 && res.Stats().Blocks > c.reserve {
				b, ok := res.TakeReady()
				if !ok {
					t.Fatal("the reserve ran out while draining it")
				}
				drained = append(drained, b)
			}
			if n := res.Stats().Blocks; c.reserve == 0 && n < 128 {
				t.Fatalf("the reserve holds %d blocks, fewer than the write takes", n)
			}

			// Each round of the write takes two reserve blocks and commits one record for them. The first two
			// records go into the write's two small rooms; the journal fills just before the record that has none.
			// When the reserve runs dry, it fills before the second record, so the refill after it fails and the
			// write takes a bitmap block.
			records, fillAt := 0, 3
			if c.reserve > 0 {
				fillAt = 2
			}
			testHookReserveUseRecord = func() {
				if records++; records == fillAt {
					fill()
				}
			}
			tookBitmapBlock := false
			// Once the write takes a block from the bitmap, another write gives a reserve block back, so the write's
			// next block in the round comes from the reserve.
			testHookBitmapBlock = func() {
				if c.reserve == 0 || tookBitmapBlock {
					return
				}
				tookBitmapBlock = true
				res.Untake(drained[0])
				drained = drained[1:]
			}
			var before uint64
			retried := false
			testHookOutOfJournalRoom = func() {
				retried = true
				before = fsys.journal.Stats().CommitCount
			}
			defer func() {
				testHookReserveUseRecord, testHookBitmapBlock, testHookOutOfJournalRoom = nil, nil, nil
			}()

			if n, errno := clone.Write(ctx, nil, data, 0); errno != 0 || int(n) != len(data) {
				t.Fatalf("write over a sparse clone as the journal filled: n=%d errno=%v", n, errno)
			}
			if !retried {
				t.Fatal("the write never ran out of journal room")
			}
			if c.reserve > 0 && !tookBitmapBlock {
				t.Fatal("the write never took a block from the bitmap")
			}
			// The journal stayed full: the rerun's main record went into the room the write kept.
			if n := fsys.journal.Stats().CommitCount - before; n != 1 {
				t.Errorf("written again without the reserve, the write committed %d records, want only its main record", n)
			}
			completeOpen()
			checkFile(t, clone, overwritten(base, 0, data))
			res.Untake(drained...)
			res.ReturnAll(ctx)
			if r := runFsck(t, fsys, fsck.DefaultOptions()); len(r.Problems) > 0 {
				t.Fatalf("fsck after the write was written again:%s", problemList(r))
			}
		})
	}
}

// Fallocate past the end of a file commits a record to grow it, so it takes its journal room on entry and waits there
// for open intents to complete, instead of failing with EIO when the journal is full.
func TestFallocateWaitsForJournalRoom(t *testing.T) {
	fsys, _, _, _ := journaledFS(t)
	f := createFile(t, fsys, "f")
	open := fillJournal(t, fsys.journal)
	done := make(chan syscall.Errno, 1)
	go func() { done <- f.Allocate(context.Background(), nil, 0, 4<<20, 0) }()
	select {
	case errno := <-done:
		t.Fatalf("fallocate into a journal full of open intents returned %v before any of them completed", errno)
	case <-time.After(300 * time.Millisecond):
	}
	for _, seq := range open {
		if err := fsys.journal.CompleteIntent(seq); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case errno := <-done:
		if errno != 0 {
			t.Fatalf("fallocate after the open intents completed: %v", errno)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fallocate still waits 10s after every open intent completed")
	}
	if ino, err := fsys.inodeTbl.Read(f.inodeNum); err != nil || ino.Size != 4<<20 {
		t.Fatalf("size after fallocate: %v %v, want %d", ino, err, 4<<20)
	}
}

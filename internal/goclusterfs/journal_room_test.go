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
		reserve int // blocks the reserve holds when the journal fills; 0 keeps them all
	}{{"reserve covers the write", 0}, {"reserve runs dry", 4}} {
		t.Run(c.name, func(t *testing.T) {
			fsys, res, clone, base := sparseClone(t)
			ctx := context.Background()
			data := pattern(9, 1<<20)

			var before uint64
			retried := false
			testHookOutOfJournalRoom = func() {
				retried = true
				before = fsys.journal.Stats().CommitCount
			}
			var drained, open []uint64
			var refilled uint64
			tookBitmapBlock := false
			// Once the write takes a block from the bitmap, the reserve refills as if another write had freed journal
			// room, so the write's next block in the round comes from the reserve; then the journal fills again.
			testHookBitmapBlock = func() {
				if c.reserve == 0 || tookBitmapBlock {
					return
				}
				tookBitmapBlock = true
				for _, seq := range open {
					if err := fsys.journal.CompleteIntent(seq); err != nil {
						t.Error(err)
					}
				}
				done := make(chan bool)
				go func() { // the write holds the inode lock, which comes after the bitmap lock a refill takes
					b, ok := res.Take(context.Background())
					refilled = b
					done <- ok
				}()
				if !<-done {
					t.Error("the reserve did not refill")
				}
				open = append(fillJournal(t, fsys.journal), fillMovingHeadRoom(t, fsys.journal)...)
			}
			defer func() { testHookOutOfJournalRoom, testHookBitmapBlock = nil, nil }()

			unlockIO, err := fsys.lockFileIO(ctx, clone.inodeNum, lock.LockModeExclusive)
			if err != nil {
				t.Fatal(err)
			}
			wrote := make(chan syscall.Errno, 1)
			go func() {
				n, errno := clone.Write(ctx, nil, data, 0)
				if errno == 0 && int(n) != len(data) {
					t.Errorf("wrote %d bytes, want %d", n, len(data))
				}
				wrote <- errno
			}()
			time.Sleep(300 * time.Millisecond) // the write takes its room, then waits for the I/O lock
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
			open = fillJournal(t, fsys.journal)
			if c.reserve > 0 {
				// A refill may use the room left for records that let the head move; with that full too, the reserve
				// gives the write only the blocks it holds now.
				open = append(open, fillMovingHeadRoom(t, fsys.journal)...)
			}
			unlockIO()

			// The journal stays full: the write finishes in the room it kept.
			select {
			case errno := <-wrote:
				if errno != 0 {
					t.Fatalf("write over a sparse clone as the journal filled: %v", errno)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("the write did not finish in 30s")
			}
			if !retried {
				t.Fatal("the write never ran out of journal room")
			}
			if c.reserve > 0 && !tookBitmapBlock {
				t.Fatal("the write never took a block from the bitmap")
			}
			if n := fsys.journal.Stats().CommitCount - before; n != 1 {
				t.Errorf("written again without the reserve, the write committed %d records, want only its main record", n)
			}
			for _, seq := range open {
				if err := fsys.journal.CompleteIntent(seq); err != nil {
					t.Fatal(err)
				}
			}
			checkFile(t, clone, overwritten(base, 0, data))
			res.Untake(append(drained, refilled)...)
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

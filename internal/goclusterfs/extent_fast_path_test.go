package goclusterfs

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/superblock"
)

// One leaf holds 1022 extents at 8 KB blocks.
func TestAppendPastOneTreeLeafSyncsAFewTimes(t *testing.T) {
	const bs = superblock.MinBlockSize
	fsys, _, _, _ := journaledImage(t, newFormattedImageAt(t, superblock.MinDeviceSize+128<<20, bs))
	withReserve(t, fsys, 256, time.Hour)
	f := createFile(t, fsys, "fragmented")
	const scattered = 1100
	for i := range scattered {
		writeAt(t, f, pattern(byte(i), bs), int64(2*i*bs))
	}
	ino, err := fsys.inodeTbl.Read(f.inodeNum)
	if err != nil || ino.ExtentCount < scattered || ino.ExtentDepth != 2 {
		t.Fatalf("inode: %d extents, depth %d, %v; want %d in a tree of several leaves", ino.ExtentCount, ino.ExtentDepth, err, scattered)
	}

	var syncs atomic.Int32
	var counting atomic.Bool
	fsys.dev.SetSyncObserver(func() {
		if counting.Load() {
			syncs.Add(1)
		}
	})
	data := pattern(7, 64*bs)
	counting.Store(true)
	writeAt(t, f, data, int64(2*scattered*bs))
	counting.Store(false)
	if n := syncs.Load(); n > 8 {
		t.Errorf("appending 64 blocks synced the device %d times; want a few, not one per block", n)
	}
	checkAt(t, f, data, int64(2*scattered*bs))
}

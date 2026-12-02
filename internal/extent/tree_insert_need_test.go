package extent

import (
	"errors"
	"testing"
)

func TestTreeBlocksToInsertCountsOnlyFullLeaves(t *testing.T) {
	env := newTreeEnv(t, 8)
	ino := env.newInode()
	env.insertScattered(ino, 37)
	env.write(ino)
	ino = env.reread(ino)
	leaves, err := env.mgr.layout(ino)
	if err != nil || len(leaves) < 2 || leaves[0].size() != 8 || leaves[len(leaves)-1].size() == 8 {
		t.Fatalf("layout: %d leaves, err %v; want full leaves and a last one with room", len(leaves), err)
	}

	intoFull := Extent{1, fakePhys + 10_000, 1, FlagAllocated | FlagShared}
	atEnd := Extent{200, fakePhys + 20_000, 1, FlagAllocated | FlagShared}
	if n, err := env.mgr.TreeBlocksToInsert(ino, atEnd); err != nil || n != 0 {
		t.Errorf("insert into the last leaf, which has room: %d tree blocks, %v; want 0", n, err)
	}
	if n, err := env.mgr.TreeBlocksToInsert(ino, intoFull); err != nil || n != 1 {
		t.Errorf("insert into the full first leaf: %d tree blocks, %v; want 1", n, err)
	}

	free := env.bm.FreeCount()
	if err := env.mgr.Insert(NoTreeAllocation(env.ctx), ino, &intoFull); !errors.Is(err, ErrTreeBlockNeeded) {
		t.Fatalf("insert into a full leaf without tree allocation: %v, want ErrTreeBlockNeeded", err)
	}
	if _, _, err := env.mgr.Lookup(ino, 1); !errors.Is(err, ErrExtentNotFound) || ino.ExtentCount != 37 || env.bm.FreeCount() != free {
		t.Fatalf("after the refused insert: lookup %v, %d extents, %d free blocks; want the inode as it was and %d free",
			err, ino.ExtentCount, env.bm.FreeCount(), free)
	}
	if err := env.mgr.Insert(NoTreeAllocation(env.ctx), ino, &atEnd); err != nil {
		t.Fatalf("insert into a leaf with room without tree allocation: %v", err)
	}
	env.write(ino)
	ino = env.reread(ino)
	if phys, err := env.mgr.LookupPhysical(ino, 200); err != nil || phys != atEnd.PhysicalBlock || env.bm.FreeCount() != free {
		t.Fatalf("block 200: %d, %v, %d free blocks; want %d and no tree block taken", phys, err, env.bm.FreeCount(), atEnd.PhysicalBlock)
	}
}

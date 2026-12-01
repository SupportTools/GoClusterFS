// Package bitmap implements block allocation tracking for GoClusterFS.
//
// The bitmap uses one bit per data block (1MB each). Bits are stored in
// 4096-byte sectors with a CRC32C checksum in the last 4 bytes.
// Bit value 0 = free, 1 = allocated.
package bitmap

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math/bits"
	"slices"
	"sync"
	"time"

	"github.com/supporttools/GoClusterFS/internal/lock"
	"github.com/supporttools/GoClusterFS/internal/logging"
	"github.com/supporttools/GoClusterFS/internal/storage"
)

const (
	// SectorSize is the size of each bitmap sector (matches storage.SectorSize).
	SectorSize = 4096

	// ChecksumSize is the size of the CRC32C checksum.
	ChecksumSize = 4

	// BitsPerSector is the number of bits stored per sector.
	// (SectorSize - ChecksumSize) * 8 = 4092 * 8 = 32736 bits
	BitsPerSector = (SectorSize - ChecksumSize) * 8

	// BytesPerSector is the usable bytes for bitmap data per sector.
	BytesPerSector = SectorSize - ChecksumSize

	// scanBytes is how much of the bitmap a count reads at once.
	scanBytes = 1 << 20
)

// Errors
var (
	ErrNoFreeBlocks     = errors.New("no free blocks available")
	ErrBlockOutOfRange  = errors.New("block number out of range")
	ErrInvalidChecksum  = errors.New("bitmap sector checksum mismatch")
	ErrAlreadyAllocated = errors.New("block already allocated")
	ErrAlreadyFree      = errors.New("block already free")
)

// TrimQueuer is the interface for queueing TRIM/discard operations.
// This allows the bitmap to notify a TRIM manager when blocks are freed,
// without creating a circular dependency between packages.
type TrimQueuer interface {
	// Queue adds a single freed block to the TRIM queue.
	Queue(blockNum uint64)
	// QueueRange adds multiple contiguous freed blocks to the TRIM queue.
	QueueRange(startBlock, count uint64)
	// SetFreeGuard makes the manager discard only blocks the guard confirms are free.
	SetFreeGuard(guard func(ctx context.Context, blocks []uint64, discard func(free []uint64)) error)
}

// Region manages block allocation using a bitmap stored on disk.
type Region struct {
	mu          sync.RWMutex
	dev         *storage.Device
	offset      uint64        // Bitmap region start offset on device
	totalBlocks uint64        // Total number of data blocks tracked
	lockMgr     *lock.Manager // For distributed locking (optional)
	nodeUUID    [16]byte      // This node's UUID for locking
	trimMgr     TrimQueuer    // Optional TRIM manager for batched discards
	noSpace     NoSpaceWait
}

// NoSpaceWait lets Alloc wait for blocks that other nodes hold in reserve.
type NoSpaceWait interface {
	WaitForPeers(ctx context.Context, waited time.Duration) bool
	Waited(d time.Duration)
}

// SetNoSpaceWait makes Alloc wait on w instead of failing when no block is free.
func (r *Region) SetNoSpaceWait(w NoSpaceWait) {
	r.noSpace = w
}

// NewRegion creates a new bitmap region manager.
//
// Parameters:
//   - dev: The storage device
//   - offset: Byte offset where bitmap region starts on device
//   - totalBlocks: Total number of data blocks to track
//   - lockMgr: Lock manager for distributed locking (can be nil for single-node)
//   - nodeUUID: This node's UUID for lock ownership
func NewRegion(dev *storage.Device, offset, totalBlocks uint64, lockMgr *lock.Manager, nodeUUID [16]byte) *Region {
	return &Region{
		dev:         dev,
		offset:      offset,
		totalBlocks: totalBlocks,
		lockMgr:     lockMgr,
		nodeUUID:    nodeUUID,
	}
}

// Alloc allocates the requested number of blocks.
// Returns the allocated block numbers, or an error if not enough free blocks.
func (r *Region) Alloc(ctx context.Context, count int) ([]uint64, error) {
	return r.AllocRuns(ctx, count, 1)
}

// AllocRuns allocates count runs of runLen contiguous blocks, each starting at a
// multiple of runLen, and returns each run's first block. runLen is 1, 2, 4 or 8.
func (r *Region) AllocRuns(ctx context.Context, count, runLen int) ([]uint64, error) {
	if runLen < 1 || runLen > 8 || 8%runLen != 0 {
		return nil, fmt.Errorf("bitmap: run length %d is not 1, 2, 4 or 8", runLen)
	}
	var start time.Time
	for {
		blocks, err := r.allocOnce(ctx, count, runLen)
		if !errors.Is(err, ErrNoFreeBlocks) || r.noSpace == nil {
			if err == nil && !start.IsZero() {
				r.noSpace.Waited(time.Since(start))
			}
			return blocks, err
		}
		waited := time.Duration(0)
		if start.IsZero() {
			start = time.Now()
		} else {
			waited = time.Since(start)
		}
		if !r.noSpace.WaitForPeers(ctx, waited) {
			return nil, err
		}
	}
}

func (r *Region) allocOnce(ctx context.Context, count, runLen int) ([]uint64, error) {
	if count <= 0 {
		return nil, nil
	}

	// Acquire distributed lock if available
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return nil, fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
		defer r.unlock()
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	starts := make([]uint64, 0, count)
	allocated := make([]uint64, 0, count*runLen)

	// Scan through sectors looking for free blocks
	numSectors := (r.totalBlocks + BitsPerSector - 1) / BitsPerSector

	for sectorIdx := uint64(0); sectorIdx < numSectors && len(starts) < count; sectorIdx++ {
		sectorData, err := r.readSector(sectorIdx)
		if err != nil {
			return nil, r.rollback(allocated, fmt.Errorf("failed to read bitmap sector %d: %w", sectorIdx, err))
		}

		modified := false
		baseBlock := sectorIdx * BitsPerSector

		// Scan bits in this sector
		for byteIdx := 0; byteIdx < BytesPerSector && len(starts) < count; byteIdx++ {
			if sectorData[byteIdx] == 0xFF {
				continue // All bits set, no free blocks in this byte
			}

			for shift := 0; shift < 8 && len(starts) < count; shift += runLen {
				first := baseBlock + uint64(byteIdx*8+shift)
				if first+uint64(runLen) > r.totalBlocks {
					break // Past the last valid block
				}
				mask := byte(1<<runLen-1) << shift
				if sectorData[byteIdx]&mask == 0 {
					sectorData[byteIdx] |= mask
					starts = append(starts, first)
					for i := range uint64(runLen) {
						allocated = append(allocated, first+i)
					}
					modified = true
				}
			}
		}

		if modified {
			if err := r.writeSector(sectorIdx, sectorData); err != nil {
				return nil, r.rollback(allocated, fmt.Errorf("failed to write bitmap sector %d: %w", sectorIdx, err))
			}
		}
	}

	if len(starts) < count {
		return nil, r.rollback(allocated, ErrNoFreeBlocks)
	}

	logging.Debugf("bitmap.Alloc: allocated blocks %v", allocated)
	return starts, nil
}

// AllocContiguous allocates the first run of count free blocks in a row and returns its first block. A run spans at
// most two bitmap sectors.
func (r *Region) AllocContiguous(ctx context.Context, count int) (uint64, error) {
	if count <= 0 || uint64(count) > BitsPerSector {
		return 0, fmt.Errorf("bitmap: a run of %d blocks", count)
	}
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return 0, fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
		defer r.unlock()
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	sectors := map[uint64][]byte{}
	run := uint64(0)
	for block := uint64(0); block < r.totalBlocks; block++ {
		idx, bit := block/BitsPerSector, block%BitsPerSector
		data := sectors[idx]
		if data == nil {
			var err error
			if data, err = r.readSector(idx); err != nil {
				return 0, fmt.Errorf("failed to read bitmap sector %d: %w", idx, err)
			}
			if idx >= 2 {
				delete(sectors, idx-2)
			}
			sectors[idx] = data
		}
		if data[bit/8]&(1<<(bit%8)) != 0 {
			run = 0
			continue
		}
		if run++; run < uint64(count) {
			continue
		}
		first := block + 1 - run
		var written []uint64
		for b := first; b <= block; b++ {
			sectors[b/BitsPerSector][b%BitsPerSector/8] |= 1 << (b % 8)
			written = append(written, b)
		}
		for i := first / BitsPerSector; i <= idx; i++ {
			if err := r.writeSector(i, sectors[i]); err != nil {
				return 0, r.rollback(written, fmt.Errorf("failed to write bitmap sector %d: %w", i, err))
			}
		}
		return first, nil
	}
	return 0, ErrNoFreeBlocks
}

// rollback frees the blocks a failed Alloc had marked and returns cause, joined
// with an error naming each block it could not free.
func (r *Region) rollback(blocks []uint64, cause error) error {
	errs := []error{cause}
	for _, b := range blocks {
		if err := r.freeBlockInSector(b); err != nil {
			errs = append(errs, fmt.Errorf("rolling back block %d: %w", b, err))
		}
	}
	if len(errs) == 1 {
		return cause
	}
	return errors.Join(errs...)
}

func (r *Region) unlock() {
	if err := r.lockMgr.Release(lock.LockTypeBlockBitmap, 0); err != nil {
		log.Printf("[WARN] bitmap: releasing the bitmap lock failed: %v", err)
	}
}

// Free releases a single block back to the free pool.
func (r *Region) Free(ctx context.Context, blockNum uint64) error {
	if blockNum >= r.totalBlocks {
		return ErrBlockOutOfRange
	}

	// Acquire distributed lock if available
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
		defer r.unlock()
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	sectorIdx := blockNum / BitsPerSector
	bitOffset := blockNum % BitsPerSector
	byteIdx := bitOffset / 8
	bitIdx := bitOffset % 8

	sectorData, err := r.readSector(sectorIdx)
	if err != nil {
		return fmt.Errorf("failed to read bitmap sector: %w", err)
	}

	// Check if already free
	if (sectorData[byteIdx] & (1 << bitIdx)) == 0 {
		logging.Debugf("bitmap.Free: block %d already free!", blockNum)
		return ErrAlreadyFree
	}

	// Clear the bit
	sectorData[byteIdx] &^= (1 << bitIdx)

	if err := r.writeSector(sectorIdx, sectorData); err != nil {
		return fmt.Errorf("failed to write bitmap sector: %w", err)
	}

	logging.Debugf("bitmap.Free: freed block %d", blockNum)

	// Queue block for TRIM if manager is configured
	if r.trimMgr != nil {
		r.trimMgr.Queue(blockNum)
	}

	return nil
}

// IsFree checks if a block is free (not allocated).
func (r *Region) IsFree(blockNum uint64) (bool, error) {
	if blockNum >= r.totalBlocks {
		return false, ErrBlockOutOfRange
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	sectorIdx := blockNum / BitsPerSector
	bitOffset := blockNum % BitsPerSector
	byteIdx := bitOffset / 8
	bitIdx := bitOffset % 8

	sectorData, err := r.readSector(sectorIdx)
	if err != nil {
		return false, fmt.Errorf("failed to read bitmap sector: %w", err)
	}

	// Bit 0 = free, bit 1 = allocated
	return (sectorData[byteIdx] & (1 << bitIdx)) == 0, nil
}

// IsAllocated checks if a block is allocated.
func (r *Region) IsAllocated(blockNum uint64) (bool, error) {
	free, err := r.IsFree(blockNum)
	return !free, err
}

// FreeCount returns the number of free blocks. It counts the on-disk bitmap on
// every call, so the result includes blocks other nodes allocated or freed.
// Sectors that cannot be read count as fully allocated.
func (r *Region) FreeCount() uint64 {
	allocated, _ := r.countAllocated()
	return r.totalBlocks - allocated
}

// TotalBlocks returns the total number of blocks tracked by this bitmap.
func (r *Region) TotalBlocks() uint64 {
	return r.totalBlocks
}

// AllocatedCount returns the number of allocated blocks.
func (r *Region) AllocatedCount() uint64 {
	return r.totalBlocks - r.FreeCount()
}

// SetTrimManager sets the TRIM manager for batched block discards.
// When set, freed blocks will be queued for TRIM rather than immediately discarded.
func (r *Region) SetTrimManager(tm TrimQueuer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trimMgr = tm
	if tm != nil {
		tm.SetFreeGuard(r.withFreeBlocks)
	}
}

// withFreeBlocks marks the blocks that are still free as allocated, calls
// discard without the bitmap lock, then frees them again. A discard can outlast
// the lock's stale threshold, so no lock is held while it runs. A crash during
// the discard leaves the blocks allocated and unreferenced, which fsck reports.
func (r *Region) withFreeBlocks(ctx context.Context, blocks []uint64, discard func(free []uint64)) error {
	reserved, err := r.flipBits(ctx, blocks, true)
	if err != nil {
		r.releaseReserved(ctx, reserved)
		return err
	}
	if len(reserved) > 0 {
		discard(reserved)
		r.releaseReserved(ctx, reserved)
	}
	return nil
}

const (
	// releaseTimeout bounds each attempt to take the bitmap lock when freeing reserved blocks.
	releaseTimeout = 30 * time.Second
	// releaseDeadline bounds all attempts, so a failing device cannot hang unmount.
	releaseDeadline = 5 * time.Minute
)

// releaseReserved frees blocks reserved for a discard. ctx may have run out
// during a slow discard, and fsck cannot repair a leaked reservation, so it
// retries until every block is free or releaseDeadline passes. Nothing else
// references these blocks.
func (r *Region) releaseReserved(ctx context.Context, blocks []uint64) {
	ctx = context.WithoutCancel(ctx)
	deadline := time.Now().Add(releaseDeadline)
	for attempt := 1; len(blocks) > 0; attempt++ {
		if time.Now().After(deadline) {
			log.Printf("[ERROR] bitmap: gave up freeing blocks %v reserved for TRIM after %v; fsck will report them as leaked", blocks, releaseDeadline)
			return
		}
		attemptCtx, cancel := context.WithTimeout(ctx, releaseTimeout)
		freed, err := r.flipBits(attemptCtx, blocks, false)
		cancel()
		blocks = slices.DeleteFunc(blocks, func(b uint64) bool { return slices.Contains(freed, b) })
		if err == nil {
			return
		}
		log.Printf("[WARN] bitmap: freeing %d blocks reserved for TRIM failed (attempt %d), retrying: %v", len(blocks), attempt, err)
		time.Sleep(time.Second)
	}
}

// Reserve picks up to n free blocks under one lock hold and calls record with
// them. Only if record reports keep does it mark them allocated. If a sector
// write then fails, it calls end and restores the sectors it changed; if end
// fails, it writes the rest again, so no block a pending record lists stays free on disk.
func (r *Region) Reserve(ctx context.Context, n int, record func([]uint64) (keep bool), end func() error) ([]uint64, error) {
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return nil, fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
		defer r.unlock()
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	numSectors := (r.totalBlocks + BitsPerSector - 1) / BitsPerSector
	var picked, changed []uint64
	sectors, originals := make(map[uint64][]byte), make(map[uint64][]byte)
	for sectorIdx := uint64(0); sectorIdx < numSectors && len(picked) < n; sectorIdx++ {
		data, err := r.readSector(sectorIdx)
		if err != nil {
			return nil, fmt.Errorf("failed to read bitmap sector %d: %w", sectorIdx, err)
		}
		original := slices.Clone(data)
		before := len(picked)
		for bit := uint64(0); bit < BitsPerSector && len(picked) < n; bit++ {
			block := sectorIdx*BitsPerSector + bit
			if block >= r.totalBlocks {
				break
			}
			if data[bit/8]&(1<<(bit%8)) == 0 {
				data[bit/8] |= 1 << (bit % 8)
				picked = append(picked, block)
			}
		}
		if len(picked) > before {
			sectors[sectorIdx], originals[sectorIdx] = data, original
			changed = append(changed, sectorIdx)
		}
	}
	if len(picked) == 0 {
		return nil, ErrNoFreeBlocks
	}
	if !record(picked) {
		return nil, errors.New("reserve not recorded")
	}
	for i, sectorIdx := range changed {
		err := r.writeSector(sectorIdx, sectors[sectorIdx])
		if err == nil {
			continue
		}
		if eerr := end(); eerr != nil {
			if rerr := r.writeSectors(changed[i:], sectors); rerr != nil {
				log.Printf("[ERROR] bitmap: reserved blocks %v may be free on disk while their record is pending: %v, %v", picked, eerr, rerr)
				return nil, fmt.Errorf("failed to write bitmap sector %d: %w", sectorIdx, err)
			}
			return picked, nil
		}
		for _, done := range changed[:i+1] {
			if rerr := r.writeSector(done, originals[done]); rerr != nil {
				log.Printf("[WARN] bitmap: restoring sector %d after a failed reserve failed, its picked blocks stay allocated: %v", done, rerr)
			}
		}
		return nil, fmt.Errorf("failed to write bitmap sector %d: %w", sectorIdx, err)
	}
	return picked, nil
}

func (r *Region) writeSectors(idx []uint64, sectors map[uint64][]byte) error {
	for _, sectorIdx := range idx {
		if err := r.writeSector(sectorIdx, sectors[sectorIdx]); err != nil {
			return fmt.Errorf("failed to write bitmap sector %d: %w", sectorIdx, err)
		}
	}
	return nil
}

// HoldAllocated takes the bitmap lock and returns the blocks of blocks that are
// allocated. The lock stays held, so none of them can be freed, until release.
// A block past the end of the volume is an error.
func (r *Region) HoldAllocated(ctx context.Context, blocks []uint64) ([]uint64, func(), error) {
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return nil, nil, fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
	}
	r.mu.Lock()
	release := func() {
		r.mu.Unlock()
		if r.lockMgr != nil {
			r.unlock()
		}
	}
	sectors := make(map[uint64][]byte)
	var allocated []uint64
	for _, b := range blocks {
		if b >= r.totalBlocks {
			release()
			return nil, nil, fmt.Errorf("block %d: %w", b, ErrBlockOutOfRange)
		}
		sectorIdx := b / BitsPerSector
		data, ok := sectors[sectorIdx]
		if !ok {
			var err error
			if data, err = r.readSector(sectorIdx); err != nil {
				release()
				return nil, nil, fmt.Errorf("failed to read bitmap sector %d: %w", sectorIdx, err)
			}
			sectors[sectorIdx] = data
		}
		bit := b % BitsPerSector
		if data[bit/8]&(1<<(bit%8)) != 0 {
			allocated = append(allocated, b)
		}
	}
	return allocated, release, nil
}

// FreeIf takes the bitmap lock, asks which of blocks to free, and frees those
// in one hold. It returns the blocks it left allocated. Freed blocks are
// queued for TRIM.
func (r *Region) FreeIf(ctx context.Context, blocks []uint64, which func([]uint64) func(uint64) bool) ([]uint64, error) {
	if len(blocks) == 0 {
		return nil, nil
	}
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return nil, fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
		defer r.unlock()
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	free := which(blocks)
	var kept []uint64
	bySector := make(map[uint64][]uint64)
	for _, b := range blocks {
		switch {
		case !free(b):
			kept = append(kept, b)
		case b >= r.totalBlocks:
			logging.Debugf("bitmap.FreeIf: block %d out of range", b)
		default:
			bySector[b/BitsPerSector] = append(bySector[b/BitsPerSector], b)
		}
	}
	for sectorIdx, sectorBlocks := range bySector {
		data, err := r.readSector(sectorIdx)
		if err != nil {
			return kept, fmt.Errorf("failed to read bitmap sector %d: %w", sectorIdx, err)
		}
		var freed []uint64
		for _, b := range sectorBlocks {
			bit := b % BitsPerSector
			mask := byte(1) << (bit % 8)
			if data[bit/8]&mask == 0 {
				log.Printf("[WARN] bitmap: freeing block %d, which is already free", b)
				continue
			}
			data[bit/8] &^= mask
			freed = append(freed, b)
		}
		if len(freed) == 0 {
			continue
		}
		if err := r.writeSector(sectorIdx, data); err != nil {
			return kept, fmt.Errorf("failed to write bitmap sector %d: %w", sectorIdx, err)
		}
		if r.trimMgr != nil {
			for _, b := range freed {
				r.trimMgr.Queue(b)
			}
		}
	}
	return kept, nil
}

// FreeBatch frees blocks in one bitmap lock hold.
func (r *Region) FreeBatch(ctx context.Context, blocks []uint64) error {
	_, err := r.FreeIf(ctx, blocks, func([]uint64) func(uint64) bool { return func(uint64) bool { return true } })
	return err
}

// flipBits marks each block allocated (or free) whose bit says otherwise, under
// the bitmap lock, and returns the blocks it changed, even on error.
func (r *Region) flipBits(ctx context.Context, blocks []uint64, allocated bool) ([]uint64, error) {
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return nil, fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
		defer r.unlock()
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	return r.flipLocked(blocks, allocated)
}

// ErrHalted means FreeBeforeEnd could not undo a free whose record stays open, so it kept the bitmap lock.
var ErrHalted = errors.New("halted holding the bitmap lock")

// FreeBeforeEnd frees blocks a pending journal record lists, flushes, and calls end to make the record's end durable,
// in one hold of the bitmap lock: a dead node's locks stay held until its replay, which frees the blocks again. A
// failed step marks the blocks allocated again; if that fails too, halt runs and the lock stays held.
func (r *Region) FreeBeforeEnd(ctx context.Context, blocks []uint64, end func() error, halt func(error)) error {
	return r.freeBeforeEnd(ctx, blocks, end, halt, nil)
}

// FreeBeforeEndFor is FreeBeforeEnd in a replay of the dead node in ownerSlot: the bitmap lock also stays in that slot
// until end returns, so if this node dies first, peers wait for that slot's next replay, which frees the blocks again.
func (r *Region) FreeBeforeEndFor(ctx context.Context, blocks []uint64, owner [16]byte, ownerSlot int, end func() error, halt func(error)) error {
	return r.freeBeforeEnd(ctx, blocks, end, halt, func() (func() error, error) {
		return r.lockMgr.KeepFor(lock.LockTypeBlockBitmap, 0, owner, ownerSlot)
	})
}

func (r *Region) freeBeforeEnd(ctx context.Context, blocks []uint64, end func() error, halt func(error), keep func() (func() error, error)) (err error) {
	if r.lockMgr != nil {
		if err := r.lockMgr.Acquire(ctx, lock.LockTypeBlockBitmap, 0, lock.LockModeExclusive); err != nil {
			return fmt.Errorf("failed to acquire bitmap lock: %w", err)
		}
	}
	held := r.lockMgr != nil
	defer func() {
		if held {
			r.unlock()
		}
	}()
	if keep != nil && r.lockMgr != nil {
		clearKept, keepErr := keep()
		if keepErr != nil {
			return fmt.Errorf("keeping the bitmap lock in the dead node's slot: %w", keepErr)
		}
		defer func() {
			if !held {
				return
			}
			if clearErr := clearKept(); clearErr != nil && err == nil {
				err = fmt.Errorf("clearing the bitmap lock kept in the dead node's slot: %w", clearErr)
			}
		}()
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	freed, err := r.flipLocked(blocks, false)
	if err == nil {
		err = r.dev.Sync()
	}
	if err == nil {
		err = end()
	}
	if err == nil {
		if r.trimMgr != nil {
			for _, b := range freed {
				r.trimMgr.Queue(b)
			}
		}
		return nil
	}
	if _, undoErr := r.flipLocked(freed, true); undoErr != nil {
		held = false
		halt(fmt.Errorf("%w; marking %d freed blocks allocated again failed: %v", err, len(freed), undoErr))
		return fmt.Errorf("%w: %w", ErrHalted, err)
	}
	return err
}

// flipLocked is flipBits for a caller that holds the bitmap lock and r.mu.
func (r *Region) flipLocked(blocks []uint64, allocated bool) ([]uint64, error) {
	bySector := make(map[uint64][]uint64)
	for _, b := range blocks {
		if b < r.totalBlocks {
			bySector[b/BitsPerSector] = append(bySector[b/BitsPerSector], b)
		}
	}

	var changed []uint64
	for sectorIdx, sectorBlocks := range bySector {
		data, err := r.readSector(sectorIdx)
		if err != nil {
			return changed, fmt.Errorf("failed to read bitmap sector %d: %w", sectorIdx, err)
		}
		var flipped []uint64
		for _, b := range sectorBlocks {
			bit := b % BitsPerSector
			mask := byte(1) << (bit % 8)
			if (data[bit/8]&mask != 0) == allocated {
				continue
			}
			data[bit/8] ^= mask
			flipped = append(flipped, b)
		}
		if len(flipped) == 0 {
			continue
		}
		if err := r.writeSector(sectorIdx, data); err != nil {
			return changed, fmt.Errorf("failed to write bitmap sector %d: %w", sectorIdx, err)
		}
		changed = append(changed, flipped...)
	}
	return changed, nil
}

// Scan reads the entire bitmap and returns free/allocated counts.
// Unlike FreeCount, it fails if any bitmap sector cannot be read.
func (r *Region) Scan(ctx context.Context) (free, allocated uint64, err error) {
	allocated, err = r.countAllocated()
	if err != nil {
		return 0, 0, err
	}
	return r.totalBlocks - allocated, allocated, nil
}

// countAllocated counts allocated blocks in the on-disk bitmap, reading up to
// 1 MB at once. A sector it cannot read counts as fully allocated, and the
// first such error is returned. It runs without r.mu so a slow scan does not
// stall this node's Alloc and Free.
func (r *Region) countAllocated() (uint64, error) {
	buf := storage.GetBuffer(scanBytes)
	defer storage.PutBuffer(buf)

	var allocated uint64
	var firstErr error
	numSectors := (r.totalBlocks + BitsPerSector - 1) / BitsPerSector
	for first := uint64(0); first < numSectors; first += scanBytes / SectorSize {
		n := min(scanBytes/SectorSize, numSectors-first)
		raw := buf.Bytes()[:n*SectorSize]
		_, readErr := r.dev.ReadAt(raw, int64(r.offset+first*SectorSize))
		for i := range n {
			sectorIdx := first + i
			var data []byte
			var err error
			if readErr == nil {
				data, err = sectorBits(raw[i*SectorSize : (i+1)*SectorSize])
			} else {
				data, err = r.readSector(sectorIdx)
			}
			blocks := min(BitsPerSector, r.totalBlocks-sectorIdx*BitsPerSector)
			if err != nil {
				allocated += blocks
				if firstErr == nil {
					firstErr = fmt.Errorf("failed to read bitmap sector %d: %w", sectorIdx, err)
				}
				continue
			}
			full := blocks / 8
			for _, b := range data[:full] {
				allocated += uint64(bits.OnesCount8(b))
			}
			if rem := blocks % 8; rem != 0 {
				allocated += uint64(bits.OnesCount8(data[full] & (1<<rem - 1)))
			}
		}
	}
	return allocated, firstErr
}

// MarkAllocated marks a specific block as allocated.
// Used during filesystem initialization or recovery.
func (r *Region) MarkAllocated(ctx context.Context, blockNum uint64) error {
	if blockNum >= r.totalBlocks {
		return ErrBlockOutOfRange
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	sectorIdx := blockNum / BitsPerSector
	bitOffset := blockNum % BitsPerSector
	byteIdx := bitOffset / 8
	bitIdx := bitOffset % 8

	sectorData, err := r.readSector(sectorIdx)
	if err != nil {
		return fmt.Errorf("failed to read bitmap sector: %w", err)
	}

	// Check if already allocated
	if (sectorData[byteIdx] & (1 << bitIdx)) != 0 {
		return ErrAlreadyAllocated
	}

	// Set the bit
	sectorData[byteIdx] |= (1 << bitIdx)

	if err := r.writeSector(sectorIdx, sectorData); err != nil {
		return fmt.Errorf("failed to write bitmap sector: %w", err)
	}

	return nil
}

// readSector reads a bitmap sector from disk.
// Returns the sector data (without checksum) or an error.
func (r *Region) readSector(sectorIdx uint64) ([]byte, error) {
	offset := int64(r.offset) + int64(sectorIdx)*SectorSize

	buf := storage.GetBuffer(SectorSize)
	defer storage.PutBuffer(buf)

	if _, err := r.dev.ReadAt(buf.Bytes()[:SectorSize], offset); err != nil {
		return nil, err
	}
	data, err := sectorBits(buf.Bytes()[:SectorSize])
	if err != nil {
		return nil, err
	}
	return slices.Clone(data), nil
}

// sectorBits checks a raw sector's checksum and returns its bitmap bytes. An
// all-zero sector was never written and is valid.
func sectorBits(raw []byte) ([]byte, error) {
	data := raw[:BytesPerSector]
	stored := binary.LittleEndian.Uint32(raw[SectorSize-ChecksumSize:])
	if stored == 0 && !slices.ContainsFunc(data, func(b byte) bool { return b != 0 }) {
		return data, nil
	}
	if stored != storage.CRC32C(data) {
		return nil, ErrInvalidChecksum
	}
	return data, nil
}

// writeSector writes a bitmap sector to disk with checksum.
func (r *Region) writeSector(sectorIdx uint64, data []byte) error {
	if len(data) != BytesPerSector {
		return fmt.Errorf("invalid sector data size: %d", len(data))
	}

	offset := int64(r.offset) + int64(sectorIdx)*SectorSize

	buf := storage.GetBuffer(SectorSize)
	defer storage.PutBuffer(buf)

	// Copy data and compute checksum
	copy(buf.Bytes()[:BytesPerSector], data)
	checksum := storage.CRC32C(buf.Bytes()[:SectorSize-ChecksumSize])
	binary.LittleEndian.PutUint32(buf.Bytes()[SectorSize-ChecksumSize:], checksum)

	_, err := r.dev.WriteAt(buf.Bytes(), offset)
	return err
}

// freeBlockInSector is an internal helper to free a block without locking.
// Used during allocation rollback.
func (r *Region) freeBlockInSector(blockNum uint64) error {
	sectorIdx := blockNum / BitsPerSector
	bitOffset := blockNum % BitsPerSector
	byteIdx := bitOffset / 8
	bitIdx := bitOffset % 8

	sectorData, err := r.readSector(sectorIdx)
	if err != nil {
		return err
	}

	sectorData[byteIdx] &^= (1 << bitIdx)

	return r.writeSector(sectorIdx, sectorData)
}

// SizeForBlocks calculates the bitmap region size needed for a given number of blocks.
func SizeForBlocks(totalBlocks uint64) uint64 {
	numSectors := (totalBlocks + BitsPerSector - 1) / BitsPerSector
	return numSectors * SectorSize
}

// BlocksPerSector returns the number of blocks tracked per bitmap sector.
func BlocksPerSector() uint64 {
	return BitsPerSector
}

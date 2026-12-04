package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestDeviceOpenNonExistent verifies error handling for missing files.
func TestDeviceOpenNonExistent(t *testing.T) {
	_, err := Open("/nonexistent/path/to/device")
	if err == nil {
		t.Error("Open should fail for non-existent path")
	}
}

// TestValidateAlignment tests the alignment validation logic.
func TestValidateAlignment(t *testing.T) {
	// Create an aligned buffer
	buf := NewAlignedBuffer(SectorSize)

	tests := []struct {
		name      string
		buf       []byte
		offset    int64
		wantError bool
	}{
		{
			name:      "aligned buffer and offset",
			buf:       buf.Bytes(),
			offset:    0,
			wantError: false,
		},
		{
			name:      "aligned buffer, aligned offset",
			buf:       buf.Bytes(),
			offset:    SectorSize,
			wantError: false,
		},
		{
			name:      "aligned buffer, unaligned offset",
			buf:       buf.Bytes(),
			offset:    1,
			wantError: true,
		},
		{
			name:      "unaligned buffer size",
			buf:       make([]byte, 100), // Not sector-aligned size
			offset:    0,
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateAlignment(tt.buf, tt.offset)
			if (err != nil) != tt.wantError {
				t.Errorf("validateAlignment() error = %v, wantError = %v", err, tt.wantError)
			}
		})
	}
}

// TestDeviceWithFile tests device operations using a regular file.
// Note: O_DIRECT may not work on all filesystems (e.g., tmpfs).
// This test creates a file and attempts O_DIRECT; skips if unsupported.
func TestDeviceWithFile(t *testing.T) {
	// Create a temp directory (not tmpfs, which doesn't support O_DIRECT)
	tmpDir := os.Getenv("GOCLUSTERFS_TEST_DIR")
	if tmpDir == "" {
		// Try current directory
		tmpDir = "."
	}

	testFile := filepath.Join(tmpDir, "test_device.bin")

	// Create a test file with some size
	f, err := os.Create(testFile)
	if err != nil {
		t.Skipf("Cannot create test file: %v", err)
	}

	// Write 1MB of zeros
	size := int64(1 << 20)
	if err := f.Truncate(size); err != nil {
		_ = f.Close()
		_ = os.Remove(testFile)
		t.Skipf("Cannot truncate test file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	defer func() { _ = os.Remove(testFile) }()

	// Try to open with O_DIRECT
	dev, err := Open(testFile)
	if err != nil {
		// O_DIRECT not supported on this filesystem
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	// Test Size()
	if dev.Size() != size {
		t.Errorf("Size() = %d, want %d", dev.Size(), size)
	}

	// Test Path()
	if dev.Path() != testFile {
		t.Errorf("Path() = %q, want %q", dev.Path(), testFile)
	}

	// Test WriteAt
	buf := NewAlignedBuffer(SectorSize)
	testData := []byte("GoClusterFS test data")
	copy(buf.Bytes(), testData)

	n, err := dev.WriteAt(buf.Bytes(), 0)
	if err != nil {
		t.Fatalf("WriteAt failed: %v", err)
	}
	if n != SectorSize {
		t.Errorf("WriteAt wrote %d bytes, want %d", n, SectorSize)
	}

	// Test Sync
	if err := dev.Sync(); err != nil {
		t.Errorf("Sync failed: %v", err)
	}

	// Test ReadAt
	readBuf := NewAlignedBuffer(SectorSize)
	n, err = dev.ReadAt(readBuf.Bytes(), 0)
	if err != nil {
		t.Fatalf("ReadAt failed: %v", err)
	}
	if n != SectorSize {
		t.Errorf("ReadAt read %d bytes, want %d", n, SectorSize)
	}

	// Verify data
	for i := 0; i < len(testData); i++ {
		if readBuf.Bytes()[i] != testData[i] {
			t.Errorf("data mismatch at byte %d: got %d, want %d",
				i, readBuf.Bytes()[i], testData[i])
			break
		}
	}
}

// TestDeviceUnalignedOperations verifies that unaligned operations are rejected.
func TestDeviceUnalignedOperations(t *testing.T) {
	tmpDir := os.Getenv("GOCLUSTERFS_TEST_DIR")
	if tmpDir == "" {
		tmpDir = "."
	}

	testFile := filepath.Join(tmpDir, "test_unaligned.bin")

	f, err := os.Create(testFile)
	if err != nil {
		t.Skipf("Cannot create test file: %v", err)
	}
	if err := f.Truncate(1 << 20); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(testFile) }()

	dev, err := Open(testFile)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	// Unaligned offset should fail
	buf := NewAlignedBuffer(SectorSize)
	_, err = dev.WriteAt(buf.Bytes(), 1) // Offset 1 is not aligned
	if err == nil {
		t.Error("WriteAt with unaligned offset should fail")
	}

	_, err = dev.ReadAt(buf.Bytes(), 1)
	if err == nil {
		t.Error("ReadAt with unaligned offset should fail")
	}

	// Unaligned buffer size should fail
	unalignedBuf := make([]byte, 100)
	_, err = dev.WriteAt(unalignedBuf, 0)
	if err == nil {
		t.Error("WriteAt with unaligned buffer should fail")
	}
}

// TestShardIndex verifies shard index calculation.
func TestShardIndex(t *testing.T) {
	tests := []struct {
		offset int64
		want   int
	}{
		{0, 0},                              // First shard
		{IOShardSize - 1, 0},                // End of first shard
		{IOShardSize, 1},                    // Start of second shard
		{IOShardSize * 63, 63},              // Last shard
		{IOShardSize * 64, 0},               // Wrap around to first shard
		{IOShardSize * 65, 1},               // Wrap around to second shard
		{IOShardSize*64 + IOShardSize/2, 0}, // Mid-block in wrapped shard
	}

	for _, tt := range tests {
		got := shardIndex(tt.offset)
		if got != tt.want {
			t.Errorf("shardIndex(%d) = %d, want %d", tt.offset, got, tt.want)
		}
	}
}

// TestConcurrentShardedIO tests that operations to different shards run in parallel.
func TestConcurrentShardedIO(t *testing.T) {
	tmpDir := os.Getenv("GOCLUSTERFS_TEST_DIR")
	if tmpDir == "" {
		tmpDir = "."
	}

	testFile := filepath.Join(tmpDir, "test_sharded_io.bin")

	f, err := os.Create(testFile)
	if err != nil {
		t.Skipf("Cannot create test file: %v", err)
	}

	// Create file large enough for multiple shards (4 MB = 4 shards)
	size := int64(4 * IOShardSize)
	if err := f.Truncate(size); err != nil {
		_ = f.Close()
		_ = os.Remove(testFile)
		t.Skipf("Cannot truncate test file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(testFile) }()

	dev, err := Open(testFile)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	// Run concurrent writes to different shards
	const numGoroutines = 4
	var wg sync.WaitGroup
	var writeCount atomic.Int32

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(shardNum int) {
			defer wg.Done()

			buf := NewAlignedBuffer(SectorSize)
			// Write identifier to detect data correctness
			buf.Bytes()[0] = byte(shardNum)

			offset := int64(shardNum) * IOShardSize
			_, err := dev.WriteAt(buf.Bytes(), offset)
			if err != nil {
				t.Errorf("WriteAt to shard %d failed: %v", shardNum, err)
				return
			}
			writeCount.Add(1)
		}(i)
	}

	wg.Wait()

	if writeCount.Load() != numGoroutines {
		t.Errorf("Expected %d writes, got %d", numGoroutines, writeCount.Load())
	}

	// Verify each shard has correct data
	for i := 0; i < numGoroutines; i++ {
		buf := NewAlignedBuffer(SectorSize)
		offset := int64(i) * IOShardSize
		_, err := dev.ReadAt(buf.Bytes(), offset)
		if err != nil {
			t.Errorf("ReadAt from shard %d failed: %v", i, err)
			continue
		}
		if buf.Bytes()[0] != byte(i) {
			t.Errorf("Shard %d has wrong data: got %d, want %d", i, buf.Bytes()[0], i)
		}
	}
}

// TestMultiShardIO tests operations that span multiple shards.
func TestMultiShardIO(t *testing.T) {
	tmpDir := os.Getenv("GOCLUSTERFS_TEST_DIR")
	if tmpDir == "" {
		tmpDir = "."
	}

	testFile := filepath.Join(tmpDir, "test_multishard.bin")

	f, err := os.Create(testFile)
	if err != nil {
		t.Skipf("Cannot create test file: %v", err)
	}

	// Create file large enough for cross-shard test
	size := int64(3 * IOShardSize)
	if err := f.Truncate(size); err != nil {
		_ = f.Close()
		_ = os.Remove(testFile)
		t.Skipf("Cannot truncate test file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(testFile) }()

	dev, err := Open(testFile)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	// Write data that spans two shards
	// Start at offset IOShardSize - SectorSize and write 2 sectors
	startOffset := IOShardSize - SectorSize
	buf := NewAlignedBuffer(2 * SectorSize)
	for i := 0; i < len(buf.Bytes()); i++ {
		buf.Bytes()[i] = byte(i % 256)
	}

	n, err := dev.WriteAt(buf.Bytes(), int64(startOffset))
	if err != nil {
		t.Fatalf("Multi-shard write failed: %v", err)
	}
	if n != 2*SectorSize {
		t.Errorf("Wrote %d bytes, expected %d", n, 2*SectorSize)
	}

	// Sync and read back
	if err := dev.Sync(); err != nil {
		t.Fatal(err)
	}

	readBuf := NewAlignedBuffer(2 * SectorSize)
	n, err = dev.ReadAt(readBuf.Bytes(), int64(startOffset))
	if err != nil {
		t.Fatalf("Multi-shard read failed: %v", err)
	}
	if n != 2*SectorSize {
		t.Errorf("Read %d bytes, expected %d", n, 2*SectorSize)
	}

	// Verify data integrity
	for i := 0; i < len(buf.Bytes()); i++ {
		if readBuf.Bytes()[i] != buf.Bytes()[i] {
			t.Errorf("Data mismatch at byte %d: got %d, want %d",
				i, readBuf.Bytes()[i], buf.Bytes()[i])
			break
		}
	}
}

func TestWriteGateRefusesWrites(t *testing.T) {
	tmpDir := os.Getenv("GOCLUSTERFS_TEST_DIR")
	if tmpDir == "" {
		tmpDir = t.TempDir()
	}
	path := filepath.Join(tmpDir, "test_gate.bin")
	if err := os.WriteFile(path, make([]byte, 2*SectorSize), 0o644); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(path) }()
	dev, err := Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	refused := errors.New("refused")
	dev.SetWriteGate(func(offset int64) error {
		if offset >= SectorSize {
			return refused
		}
		return nil
	})
	buf := NewAlignedBuffer(SectorSize)
	copy(buf.Bytes(), bytes.Repeat([]byte{'x'}, SectorSize))
	if _, err := dev.WriteAt(buf.Bytes(), 0); err != nil {
		t.Fatalf("write the gate allows: %v", err)
	}
	if _, err := dev.WriteAtUnsharded(buf.Bytes(), SectorSize); !errors.Is(err, refused) {
		t.Fatalf("write the gate refuses = %v, want %v", err, refused)
	}
	if _, err := dev.ReadAt(buf.Bytes(), SectorSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), make([]byte, SectorSize)) {
		t.Error("a refused write reached the device")
	}
}

// A write that passed its gate and then waited for its shard lock asks again
// before it lands, so a gate that turned against it while it waited stops it.
func TestWriteRechecksGateAfterWaitingForItsShard(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dev.img")
	if err := os.WriteFile(path, make([]byte, 2*SectorSize), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, err := Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	refused := errors.New("refused")
	var stale atomic.Bool
	passed := make(chan struct{})
	var once sync.Once
	dev.SetWriteGate(func(int64) error {
		if stale.Load() {
			return refused
		}
		once.Do(func() { close(passed) })
		return nil
	})
	dev.SetWriteFresh(func(int64) bool { return !stale.Load() })

	startShard, endShard := dev.lockIORange(0, SectorSize)
	buf := NewAlignedBuffer(SectorSize)
	copy(buf.Bytes(), bytes.Repeat([]byte{'x'}, SectorSize))
	done := make(chan error, 1)
	go func() {
		_, err := dev.WriteAt(buf.Bytes(), 0)
		done <- err
	}()
	<-passed
	stale.Store(true)
	dev.unlockIORange(startShard, endShard)

	if err := <-done; !errors.Is(err, refused) {
		t.Fatalf("write whose gate went stale while it waited = %v, want %v", err, refused)
	}
	got := NewAlignedBuffer(SectorSize)
	if _, err := dev.ReadAt(got.Bytes(), 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), make([]byte, SectorSize)) {
		t.Error("a write refused after its wait reached the device")
	}
}

func TestLastErrorHoldsTheLatestFailureUntilASuccess(t *testing.T) {
	var d Device
	if d.LastError() != nil {
		t.Fatal("a new device reports an error")
	}
	d.record(syscall.EIO)
	d.record(io.EOF)
	if !errors.Is(d.LastError(), syscall.EIO) {
		t.Fatalf("LastError = %v, want EIO; EOF is not a device failure", d.LastError())
	}
	d.record(nil)
	if d.LastError() != nil {
		t.Errorf("LastError after a successful I/O = %v, want nil", d.LastError())
	}
}

func TestFailedReadIsRecorded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dev.img")
	if err := os.WriteFile(path, make([]byte, 2*SectorSize), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, err := Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	buf := NewAlignedBuffer(SectorSize).Bytes()
	if _, err := dev.ReadAt(buf, 0); err != nil || dev.LastError() != nil {
		t.Fatalf("ReadAt = %v, LastError = %v", err, dev.LastError())
	}
	_ = dev.file.Close()
	if _, err := dev.ReadAt(buf, 0); err == nil || dev.LastError() == nil {
		t.Errorf("ReadAt on a closed file = %v, LastError = %v, want both set", err, dev.LastError())
	}
}

// Offsets come from on-disk block numbers, so damage can put them anywhere: every read and write outside the device
// fails with ErrOutOfRange instead of reaching the shard locks.
func TestDeviceRefusesIOOutsideIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dev.img")
	if err := os.WriteFile(path, make([]byte, 2*SectorSize), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, err := Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	fromFuzz := uint64(0x8303130327600000)
	one, two := NewAlignedBuffer(SectorSize).Bytes(), NewAlignedBuffer(2*SectorSize).Bytes()
	cases := []struct {
		name   string
		buf    []byte
		offset int64
	}{
		{"negative", one, -SectorSize},
		{"block number that overflowed", one, int64(fromFuzz)},
		{"at the end", one, 2 * SectorSize},
		{"across the end", two, SectorSize},
		{"near the largest offset", one, (1<<63 - 1) &^ (SectorSize - 1)},
	}
	ops := map[string]func([]byte, int64) (int, error){
		"ReadAt": dev.ReadAt, "ReadAtUnsharded": dev.ReadAtUnsharded, "WriteAt": dev.WriteAt, "WriteAtUnsharded": dev.WriteAtUnsharded,
	}
	for _, c := range cases {
		for name, op := range ops {
			if _, err := op(c.buf, c.offset); !errors.Is(err, ErrOutOfRange) {
				t.Errorf("%s %s (%d bytes at %d) = %v, want ErrOutOfRange", name, c.name, len(c.buf), c.offset, err)
			}
		}
	}
	if _, err := dev.ReadAt(one, SectorSize); err != nil {
		t.Errorf("read of the last sector: %v", err)
	}
}

// A reservation conflict means another node fenced this one: the handler runs once, whichever I/O hit it first.
func TestFencedHandlerRunsOnce(t *testing.T) {
	var d Device
	var calls []error
	d.SetFencedHandler(func(err error) { calls = append(calls, err) })
	d.record(syscall.EIO)
	d.record(syscall.EBADE)
	d.record(fmt.Errorf("write: %w", syscall.EBADE))
	if len(calls) != 1 || !errors.Is(calls[0], syscall.EBADE) {
		t.Errorf("fenced handler calls: %v, want one with EBADE", calls)
	}
}

func TestQuiesceWaitsForIOInFlightAndHoldsNewIO(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dev.img")
	if err := os.WriteFile(path, make([]byte, 2*SectorSize), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, err := Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()

	writing, finishWrite := make(chan struct{}), make(chan struct{})
	releaseWrite := sync.OnceFunc(func() { close(finishWrite) })
	defer releaseWrite()
	var once sync.Once
	dev.SetWriteFresh(func(int64) bool {
		once.Do(func() { close(writing); <-finishWrite })
		return true
	})
	wrote := make(chan error, 1)
	go func() {
		_, err := dev.WriteAt(NewAlignedBuffer(SectorSize).Bytes(), 0)
		wrote <- err
	}()
	<-writing

	quiesced, finishQuiesce, quiesceDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	releaseQuiesce := sync.OnceFunc(func() { close(finishQuiesce) })
	defer releaseQuiesce()
	go func() {
		quiesceDone <- dev.Quiesce(func() error {
			close(quiesced)
			<-finishQuiesce
			return nil
		})
	}()
	select {
	case <-quiesced:
		t.Fatal("Quiesce ran while a write was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	releaseWrite()
	<-quiesced
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}

	read := make(chan error, 1)
	go func() {
		_, err := dev.ReadAt(NewAlignedBuffer(SectorSize).Bytes(), SectorSize)
		read <- err
	}()
	select {
	case err := <-read:
		t.Fatalf("a read ran while Quiesce held the device: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	releaseQuiesce()
	if err := <-quiesceDone; err != nil {
		t.Fatal(err)
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
}

func openTwoSectorDevice(t *testing.T) *Device {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dev.img")
	if err := os.WriteFile(path, make([]byte, 2*SectorSize), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, err := Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	t.Cleanup(func() { _ = dev.Close() })
	return dev
}

// A device the kernel removed shrinks to nothing, so writes fail with ENOSPC; that calls the gone handler once, with
// the new size. ENOSPC from a device that kept its size does not.
func TestGoneHandlerSeesARemovedDevice(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dev.img")
	if err := os.WriteFile(path, make([]byte, 2*SectorSize), 0o600); err != nil {
		t.Fatal(err)
	}
	dev, err := Open(path)
	if err != nil {
		t.Skipf("O_DIRECT not supported: %v", err)
	}
	defer func() { _ = dev.Close() }()
	var gone []error
	dev.SetGoneHandler(func(err error) { gone = append(gone, err) })
	fault := syscall.ENOSPC
	dev.SetWriteFault(func(int64) error { return fault })
	write := func() { _, _ = dev.WriteAt(NewAlignedBuffer(SectorSize).Bytes(), 0) }

	write()
	if len(gone) != 0 {
		t.Fatalf("ENOSPC from a device that kept its size called the gone handler: %v", gone)
	}
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	write()
	fault = syscall.ENXIO
	write()
	if len(gone) != 1 || !errors.Is(gone[0], syscall.ENOSPC) || !strings.Contains(gone[0].Error(), "now 0 bytes, not 8192") {
		t.Errorf("gone handler calls %v, want one with ENOSPC naming the new size once the device shrank", gone)
	}
}

func TestGoneHandlerSeesENXIO(t *testing.T) {
	dev := openTwoSectorDevice(t)
	var gone []error
	dev.SetGoneHandler(func(err error) { gone = append(gone, err) })
	dev.SetWriteFault(func(int64) error { return syscall.ENXIO })
	_, _ = dev.WriteAt(NewAlignedBuffer(SectorSize).Bytes(), 0)
	if len(gone) != 1 || !errors.Is(gone[0], syscall.ENXIO) {
		t.Errorf("gone handler calls %v, want one with ENXIO", gone)
	}
}

// A write the device refused with EBADE runs again once rekey restored access, and the fenced handler stays quiet.
func TestRekeyedWriteRunsAgain(t *testing.T) {
	dev := openTwoSectorDevice(t)
	var restored atomic.Bool
	dev.SetWriteFault(func(int64) error {
		if restored.Load() {
			return nil
		}
		return syscall.EBADE
	})
	var rekeys atomic.Int32
	dev.SetRekey(func(error) error {
		rekeys.Add(1)
		restored.Store(true)
		return nil
	})
	var fenced atomic.Int32
	dev.SetFencedHandler(func(error) { fenced.Add(1) })

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := dev.WriteAt(NewAlignedBuffer(SectorSize).Bytes(), 0)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("write after rekey: %v", err)
		}
	}
	if rekeys.Load() != 1 || fenced.Load() != 0 {
		t.Errorf("rekeys %d, fenced %d; want one rekey for every write refused before it, and no fencing", rekeys.Load(), fenced.Load())
	}
}

// A failed rekey returns the EBADE, calls the fenced handler once, and is not tried again.
func TestFailedRekeyFences(t *testing.T) {
	dev := openTwoSectorDevice(t)
	dev.SetWriteFault(func(int64) error { return syscall.EBADE })
	var rekeys, fenced atomic.Int32
	dev.SetRekey(func(error) error {
		rekeys.Add(1)
		return errors.New("slot taken")
	})
	dev.SetFencedHandler(func(error) { fenced.Add(1) })
	for i := 0; i < 2; i++ {
		if _, err := dev.WriteAt(NewAlignedBuffer(SectorSize).Bytes(), 0); !errors.Is(err, syscall.EBADE) {
			t.Errorf("write %d: %v, want EBADE", i, err)
		}
	}
	if rekeys.Load() != 1 || fenced.Load() != 1 {
		t.Errorf("rekeys %d, fenced %d; want one of each", rekeys.Load(), fenced.Load())
	}
}

// HoldWrites waits for writes in flight and holds new ones, but lets reads through.
func TestHoldWritesLetsReadsThrough(t *testing.T) {
	dev := openTwoSectorDevice(t)
	held := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- dev.HoldWrites(func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	if _, err := dev.ReadAt(NewAlignedBuffer(SectorSize).Bytes(), 0); err != nil {
		t.Fatalf("read while writes are held: %v", err)
	}
	wrote := make(chan error, 1)
	go func() {
		_, err := dev.WriteAt(NewAlignedBuffer(SectorSize).Bytes(), SectorSize)
		wrote <- err
	}()
	select {
	case err := <-wrote:
		t.Fatalf("a write ran while writes were held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
}

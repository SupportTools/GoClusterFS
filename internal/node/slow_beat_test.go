package node

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/supporttools/GoClusterFS/internal/storage"
)

// A heartbeat write that takes longer than HeartbeatTimeout/2 but lands inside stallLimit, as during a storage path
// failover, keeps the slot. A data write still needs a heartbeat issued less than HeartbeatTimeout/2 ago.
func TestSlowHeartbeatWriteKeepsTheSlot(t *testing.T) {
	dev, cleanup := createTestDevice(t, 10<<20)
	defer cleanup()
	n := registerStalledNode(t, dev)
	if err := n.reg.beat(n.slot); err != nil {
		t.Fatal(err)
	}
	before, err := n.reg.readSlot(n.slot)
	if err != nil {
		t.Fatal(err)
	}
	slotOffset := int64(n.reg.offset) + int64(n.slot)*SlotSize
	const writeTime = HeartbeatTimeout/2 + time.Second
	var slowed atomic.Bool
	dev.SetWriteObserver(func(offset int64, _ int) {
		if offset == slotOffset && slowed.CompareAndSwap(false, true) {
			time.Sleep(writeTime)
		}
	})
	defer dev.SetWriteObserver(nil)

	if err := n.reg.beat(n.slot); err != nil {
		t.Fatalf("a heartbeat whose write took %v = %v, want nil", writeTime, err)
	}
	n.mu.Lock()
	losses := append([]SlotLoss(nil), n.losses...)
	n.mu.Unlock()
	if len(losses) != 0 {
		t.Fatalf("the node stopped after a heartbeat that landed: %v", losses)
	}
	after, err := n.reg.readSlot(n.slot)
	if err != nil || after.HeartbeatSeq <= before.HeartbeatSeq {
		t.Fatalf("slot after the slow heartbeat: seq %d, %v; want past %d", after.HeartbeatSeq, err, before.HeartbeatSeq)
	}

	const dataOffset = 1 << 20
	if n.reg.WriteFresh(dataOffset) {
		t.Errorf("a data write counts as fresh on a heartbeat issued %v ago", writeTime)
	}
	data := storage.NewAlignedBuffer(storage.SectorSize)
	if _, err := dev.WriteAt(data.Bytes(), dataOffset); err != nil {
		t.Errorf("a data write after the slow heartbeat: %v", err)
	}
	if !n.reg.WriteFresh(dataOffset) {
		t.Error("the data write landed without a fresh heartbeat")
	}
}

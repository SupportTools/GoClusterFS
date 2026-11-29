package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"slices"

	"github.com/supporttools/GoClusterFS/internal/storage"
)

// Recovery errors
var (
	ErrRecoveryFailed = errors.New("journal recovery failed")
	ErrCorruptTxn     = errors.New("corrupt transaction found")
	ErrUnexpectedEnd  = errors.New("unexpected end of journal data")
)

// RecoveredTxn represents a transaction found during recovery.
type RecoveredTxn struct {
	Header  *TxnHeader
	Entries []*RecoveredEntry
	RawData []byte
	// Completed is set when an IntentCompletion follows it; only scans that ask for completed transactions see them.
	Completed bool
	// Abandoned is set when its completion says its commit failed, so its operation never ran.
	Abandoned bool
}

// RecoveredEntry represents an entry from a recovered transaction.
type RecoveredEntry struct {
	Entry   *TxnEntry
	Payload []byte
}

// RecoveryStats tracks statistics about the recovery process.
type RecoveryStats struct {
	TxnScanned        int
	TxnCommitted      int
	TxnIncomplete     int
	EntriesReplayed   int
	BytesScanned      uint32
	Errors            int
	IntentCompletions int // Number of intent completion records found
	IntentsSkipped    int // Number of intents skipped (already completed)
	ReservedFreed     int // Unused reserved blocks given back after replay
}

// RecoveryHandler is called for each committed transaction during replay.
// Implementations should apply the transaction idempotently.
// Return nil to continue, or an error to abort recovery.
type RecoveryHandler func(txn *RecoveredTxn) error

// Recover performs journal recovery on a region.
// It scans from head to tail and calls the handler for each committed transaction.
//
// The recovery protocol:
// 1. Check if recovery is needed (State != Clean)
// 2. Mark state as Recovering
// 3. Scan from head to tail
// 4. For each committed transaction, call handler
// 5. On success, mark state as Clean and reset pointers
//
// A journal left Recovering by a failed or interrupted replay is replayed
// again from the first transaction not yet replayed: the head moves past
// each transaction once its handler returns.
func Recover(region *Region, handler RecoveryHandler) (*RecoveryStats, error) {
	return RecoverChecked(region, handler, nil)
}

// RecoverChecked is Recover with check called before each transaction and
// before the final reset. Replay stops, leaving the journal Recovering, as
// soon as check fails; cross-node replay uses it to stop once it loses the
// slot's recovery lease.
func RecoverChecked(region *Region, handler RecoveryHandler, check func() error) (*RecoveryStats, error) {
	return RecoverReleasing(region, handler, check, nil)
}

// ReleaseFunc frees blocks a dead node reserved and never used, and calls complete before any other node can
// allocate them; complete makes the completion of their reserve records durable.
type ReleaseFunc func(blocks []uint64, complete func() error) error

// RecoverReleasing is RecoverChecked that first passes release the blocks pending reserve records hold that no
// record used, and completes those records, before replay moves the head past them. A replay that stops later then
// neither leaks the blocks nor frees them again. A journal too full to record the completions frees them after
// replay instead, as before: a replay that stops part way then leaks them for fsck.
func RecoverReleasing(region *Region, handler RecoveryHandler, check func() error, release ReleaseFunc) (*RecoveryStats, error) {
	if !region.NeedsRecovery() {
		return &RecoveryStats{}, nil
	}
	stats := &RecoveryStats{}
	var late []uint64
	if release != nil {
		reserved, seqs, err := ReservedUnused(region)
		if err != nil {
			return nil, fmt.Errorf("failed to find unused reserved blocks: %w", err)
		}
		if len(reserved) > 0 && check != nil {
			if err := check(); err != nil {
				return stats, fmt.Errorf("recovery stopped before freeing reserved blocks: %w", err)
			}
		}
		if len(reserved) > 0 {
			err := release(reserved, func() error { return CompleteReserves(region, seqs) })
			switch {
			case err == nil:
				stats.ReservedFreed = len(reserved)
			case errors.Is(err, ErrJournalFull):
				late = reserved
			default:
				return stats, fmt.Errorf("failed to free %d unused reserved blocks: %w", len(reserved), err)
			}
		}
	}

	// Mark as recovering
	if err := region.MarkRecovering(); err != nil {
		return nil, fmt.Errorf("failed to mark journal as recovering: %w", err)
	}

	// Scan and recover
	advance := func(seq uint64, next uint32) error {
		if err := region.Sync(); err != nil {
			return err
		}
		return region.Checkpoint(seq, next)
	}
	if err := scanJournal(region, handler, stats, check, advance, false); err != nil {
		// Leave the journal Recovering so the next attempt resumes it
		return stats, fmt.Errorf("recovery failed: %w", err)
	}
	if check != nil {
		if err := check(); err != nil {
			return stats, fmt.Errorf("recovery stopped before reset: %w", err)
		}
	}
	if len(late) > 0 {
		if err := release(late, func() error { return nil }); err != nil {
			return stats, fmt.Errorf("failed to free %d unused reserved blocks: %w", len(late), err)
		}
		stats.ReservedFreed = len(late)
	}

	// Success - reset the journal
	if err := region.Reset(); err != nil {
		return stats, fmt.Errorf("failed to reset journal after recovery: %w", err)
	}

	return stats, nil
}

// scanForCompletions scans the journal for IntentCompletion records.
// This is Phase 1 of the two-phase recovery protocol.
// Records are identified by IntentCompletionMagic (0x43544E49 "INTC").
func scanForCompletions(region *Region, head, tail, dataAreaSize uint32, completed, abandoned map[uint64]bool, stats *RecoveryStats) error {
	span := ringSpan(head, tail, dataAreaSize)
	pos := head
	for scanned := uint32(0); scanned < span; {
		pos %= dataAreaSize
		remaining := span - scanned

		if remaining < 4 {
			// Not enough data for even a magic number
			break
		}

		// Read one sector to examine the magic number
		sectorBuf := make([]byte, storage.SectorSize)
		n, err := region.ReadAt(sectorBuf, pos)
		if err != nil || n < 4 {
			break
		}

		// Check magic number to determine record type
		magic := uint32(sectorBuf[0]) | uint32(sectorBuf[1])<<8 | uint32(sectorBuf[2])<<16 | uint32(sectorBuf[3])<<24

		if magic == IntentCompletionMagic {
			// This is an IntentCompletion record
			ic, err := DeserializeIntentCompletion(sectorBuf)
			if err == nil {
				completed[ic.IntentSeq] = true
				stats.IntentCompletions++
			}
			// Advance by one aligned sector (IntentCompletion is padded to 512 bytes)
			pos, scanned = pos+storage.SectorSize, scanned+storage.SectorSize
		} else if magic == TxnMagic {
			header, err := DeserializeTxnHeader(sectorBuf[:TxnHeaderSize])
			if err != nil || header.TotalLength < TxnHeaderSize || header.TotalLength > remaining {
				break
			}
			if header.Type == TxnTypeIntentComplete && (header.TotalLength == completionLength || header.TotalLength == abandonLength) {
				seq := binary.LittleEndian.Uint64(sectorBuf[TxnHeaderSize:completionLength])
				completed[seq] = true
				if header.TotalLength == abandonLength && binary.LittleEndian.Uint64(sectorBuf[completionLength:abandonLength]) == completionAbandoned {
					abandoned[seq] = true
				}
				stats.IntentCompletions++
			}
			// Advance by aligned transaction length
			alignedLen := ((header.TotalLength + storage.SectorSize - 1) / storage.SectorSize) * storage.SectorSize
			pos, scanned = pos+alignedLen, scanned+alignedLen
		} else {
			// Unknown record type - corruption or end of valid data
			break
		}
	}

	return nil
}

// ringSpan returns the bytes from head to tail; a tail at the end of the data area is the end, not 0.
func ringSpan(head, tail, dataAreaSize uint32) uint32 {
	if tail >= head {
		return tail - head
	}
	return dataAreaSize - head + tail
}

// scanJournal scans the journal from head to tail, recovering transactions.
// It implements the two-phase intent logging recovery protocol:
// Phase 1: Scan for IntentCompletion records to find completed intents
// Phase 2: Replay only transactions without matching completion records
// scanJournal replays committed, uncompleted transactions. check runs before
// each one and before recording it; advance, when set, records progress after
// each one is applied, once its writes are flushed.
func scanJournal(region *Region, handler RecoveryHandler, stats *RecoveryStats,
	check func() error, advance func(seq uint64, next uint32) error, includeCompleted bool) error {
	sb := region.Superblock()
	head := sb.HeadOffset
	tail := sb.TailOffset
	dataAreaSize := sb.DataAreaSize

	// Handle empty journal
	if head == tail {
		return nil
	}

	span := ringSpan(head, tail, dataAreaSize)
	if sb.Version >= 2 {
		span = currentSpan(region, sb, span, stats)
		tail = (head + span) % dataAreaSize
	}

	// Phase 1: Scan for intent completion records
	completedIntents, abandonedIntents := make(map[uint64]bool), make(map[uint64]bool)
	if err := scanForCompletions(region, head, tail, dataAreaSize, completedIntents, abandonedIntents, stats); err != nil {
		return fmt.Errorf("phase 1 completion scan failed: %w", err)
	}

	// Phase 2: Replay transactions that are not completed
	pos := head
	for scanned := uint32(0); scanned < span; {
		pos %= dataAreaSize
		remaining := span - scanned

		if remaining < TxnHeaderSize {
			// Not enough data for a transaction header
			stats.TxnIncomplete++
			break
		}

		// Read at least one sector to get the header
		// (pos is sector-aligned because we advance by alignedLen)
		initialReadSize := storage.SectorSize
		if remaining < uint32(initialReadSize) {
			initialReadSize = int(remaining)
		}
		initialBuf := make([]byte, initialReadSize)
		n, err := region.ReadAt(initialBuf, pos)
		if err != nil {
			stats.Errors++
			return fmt.Errorf("failed to read txn header at %d: %w", pos, err)
		}
		if n < TxnHeaderSize {
			stats.TxnIncomplete++
			break
		}

		// Check magic number to determine record type
		magic := uint32(initialBuf[0]) | uint32(initialBuf[1])<<8 | uint32(initialBuf[2])<<16 | uint32(initialBuf[3])<<24

		// Skip IntentCompletion records (already processed in Phase 1)
		if magic == IntentCompletionMagic {
			pos, scanned = pos+storage.SectorSize, scanned+storage.SectorSize
			continue
		}

		// Parse header
		txnHeader, err := DeserializeTxnHeader(initialBuf[:TxnHeaderSize])
		if err != nil {
			// Invalid header - could be garbage or partial write
			// In a production system, we might try to scan forward for next valid header
			stats.TxnIncomplete++
			break
		}

		stats.TxnScanned++

		// Validate transaction length
		if txnHeader.TotalLength < TxnHeaderSize || txnHeader.TotalLength > remaining {
			stats.TxnIncomplete++
			break
		}

		// Read full transaction if it spans multiple sectors
		var txnBuf []byte
		if txnHeader.TotalLength <= uint32(initialReadSize) {
			// Transaction fits in initial read
			txnBuf = initialBuf[:txnHeader.TotalLength]
		} else {
			// Need to read more - do one aligned read from pos for the whole txn
			alignedTxnLen := ((txnHeader.TotalLength + storage.SectorSize - 1) / storage.SectorSize) * storage.SectorSize
			txnBuf = make([]byte, alignedTxnLen)
			n, err = region.ReadAt(txnBuf, pos)
			if err != nil || uint32(n) < txnHeader.TotalLength {
				stats.Errors++
				return fmt.Errorf("failed to read full txn at %d: %w", pos, err)
			}
			txnBuf = txnBuf[:txnHeader.TotalLength]
		}

		// Validate checksum
		if err := ValidateTxnChecksum(txnBuf); err != nil {
			// Checksum mismatch - transaction was not fully committed
			stats.TxnIncomplete++
			break
		}

		// Only replay committed transactions
		if txnHeader.Type == TxnTypeCommit {
			stats.TxnCommitted++

			// Check if this intent has already been completed
			// (has a matching IntentCompletion record)
			if completedIntents[txnHeader.Seq] && !includeCompleted {
				stats.IntentsSkipped++
				// Skip to next record without replaying
				alignedLen := ((txnHeader.TotalLength + storage.SectorSize - 1) / storage.SectorSize) * storage.SectorSize
				pos, scanned = pos+alignedLen, scanned+alignedLen
				stats.BytesScanned += alignedLen
				continue
			}

			// Parse entries
			recoveredTxn, err := parseTxnEntries(txnHeader, txnBuf)
			if err != nil {
				stats.Errors++
				return fmt.Errorf("failed to parse txn entries: %w", err)
			}
			recoveredTxn.Completed = completedIntents[txnHeader.Seq]
			recoveredTxn.Abandoned = abandonedIntents[txnHeader.Seq]

			if check != nil {
				if err := check(); err != nil {
					return fmt.Errorf("replay stopped before txn %d: %w", txnHeader.Seq, err)
				}
			}

			// Call recovery handler
			if handler != nil {
				if err := handler(recoveredTxn); err != nil {
					stats.Errors++
					return fmt.Errorf("handler failed for txn %d: %w", txnHeader.Seq, err)
				}
			}

			stats.EntriesReplayed += len(recoveredTxn.Entries)

			if check != nil {
				if err := check(); err != nil {
					return fmt.Errorf("replay stopped after txn %d: %w", txnHeader.Seq, err)
				}
			}
			if advance != nil {
				next := pos + ((txnHeader.TotalLength+storage.SectorSize-1)/storage.SectorSize)*storage.SectorSize
				if next > dataAreaSize {
					next -= dataAreaSize
				}
				if err := advance(txnHeader.Seq, next); err != nil {
					return fmt.Errorf("failed to record replay of txn %d: %w", txnHeader.Seq, err)
				}
			}
		}

		// Advance position (account for sector alignment)
		alignedLen := ((txnHeader.TotalLength + storage.SectorSize - 1) / storage.SectorSize) * storage.SectorSize
		pos, scanned = pos+alignedLen, scanned+alignedLen
		stats.BytesScanned += alignedLen
	}

	return nil
}

// currentSpan returns how much of the span from the head holds records this mount of the journal wrote, in order.
// The tail in the superblock can land without the record it covers, which leaves an older record there: one from an
// earlier mount, or from the previous lap of the ring. Scanning stops at the first record that is not the next.
func currentSpan(region *Region, sb JournalSuperblock, span uint32, stats *RecoveryStats) uint32 {
	pos, next := sb.HeadOffset, sb.LastCheckpointSeq+1
	for scanned := uint32(0); scanned < span; next++ {
		remaining := span - scanned
		header, err := currentRecord(region, sb, pos, remaining, next)
		if err != nil {
			log.Printf("[Recovery] journal: stopping %d bytes before the tail at %d: %v", remaining, pos, err)
			stats.TxnIncomplete++
			return scanned
		}
		size := sectorAligned(header.TotalLength)
		pos, scanned = (pos+size)%sb.DataAreaSize, scanned+size
	}
	return span
}

// currentRecord returns the header of the record at pos if it is intact and is record seq of this mount.
func currentRecord(region *Region, sb JournalSuperblock, pos, remaining uint32, seq uint64) (*TxnHeader, error) {
	if remaining < storage.SectorSize {
		return nil, errors.New("partial sector")
	}
	first := make([]byte, storage.SectorSize)
	if _, err := region.ReadAt(first, pos); err != nil {
		return nil, err
	}
	header, err := DeserializeTxnHeader(first[:TxnHeaderSize])
	switch {
	case err != nil:
		return nil, err
	case header.TotalLength < TxnHeaderSize || header.TotalLength > remaining || sectorAligned(header.TotalLength) > remaining:
		return nil, fmt.Errorf("length %d", header.TotalLength)
	case header.OwnerNodeUUID != sb.NodeUUID || header.OwnerGeneration != sb.NodeGeneration:
		return nil, fmt.Errorf("record from node %x generation %d", header.OwnerNodeUUID[:4], header.OwnerGeneration)
	case header.Seq != seq:
		return nil, fmt.Errorf("record %d where %d is next", header.Seq, seq)
	}
	buf := first
	if header.TotalLength > storage.SectorSize {
		buf = make([]byte, sectorAligned(header.TotalLength))
		if _, err := region.ReadAt(buf, pos); err != nil {
			return nil, err
		}
	}
	if err := ValidateTxnChecksum(buf[:header.TotalLength]); err != nil {
		return nil, err
	}
	return header, nil
}

// parseTxnEntries parses all entries from a transaction buffer.
func parseTxnEntries(header *TxnHeader, buf []byte) (*RecoveredTxn, error) {
	txn := &RecoveredTxn{
		Header:  header,
		Entries: make([]*RecoveredEntry, 0, min(header.EntryCount, uint32(len(buf)/TxnEntryHeaderSize))),
		RawData: buf,
	}

	offset := TxnHeaderSize
	for i := uint32(0); i < header.EntryCount; i++ {
		if offset+TxnEntryHeaderSize > len(buf) {
			return nil, ErrCorruptTxn
		}

		entry, err := DeserializeTxnEntry(buf[offset:])
		if err != nil {
			return nil, err
		}

		if entry.Length < TxnEntryHeaderSize || offset+int(entry.Length) > len(buf) {
			return nil, ErrCorruptTxn
		}

		payloadStart := offset + TxnEntryHeaderSize
		payloadEnd := offset + int(entry.Length)

		txn.Entries = append(txn.Entries, &RecoveredEntry{
			Entry:   entry,
			Payload: buf[payloadStart:payloadEnd],
		})

		offset += int(entry.Length)
	}

	return txn, nil
}

// MarkRecovering sets the journal state to Recovering.
// This is exposed on Region for the recovery protocol.
func (r *Region) MarkRecovering() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.superblock.State == JournalStateRecovering {
		return nil // Already recovering
	}

	r.superblock.State = JournalStateRecovering
	return r.writeSuperblock() // Use unlocked helper since we hold the lock
}

// RecoverPrint is a simple handler that prints recovered transactions.
// Useful for debugging and testing.
func RecoverPrint(txn *RecoveredTxn) error {
	fmt.Printf("Recovered txn seq=%d entries=%d\n", txn.Header.Seq, len(txn.Entries))
	for i, entry := range txn.Entries {
		fmt.Printf("  [%d] op=%s len=%d\n", i, entry.Entry.OpType, entry.Entry.Length)
	}
	return nil
}

// PendingCommitted counts the committed transactions a replay of the journal at offset would apply, which resetting
// the journal drops. It returns an error when it cannot tell: the header or a record cannot be read, or the state is
// unusable.
func PendingCommitted(dev *storage.Device, offset, size uint64) (int, error) {
	region, err := OpenRegionForRecovery(dev, offset, size)
	if errors.Is(err, ErrJournalUninitialized) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = region.Close() }()
	if err := region.Superblock().checkState(); err != nil {
		return 0, err
	}
	_, stats, err := DryRunRecover(region)
	return stats.TxnCommitted - stats.IntentsSkipped, err
}

// DryRunRecover scans the journal without modifying state.
// Returns the list of transactions that would be replayed.
func DryRunRecover(region *Region) ([]*RecoveredTxn, *RecoveryStats, error) {
	if !region.NeedsRecovery() {
		return nil, &RecoveryStats{}, nil
	}
	if err := region.Superblock().checkVersion(); err != nil {
		return nil, &RecoveryStats{}, err
	}

	var txns []*RecoveredTxn
	stats := &RecoveryStats{}

	// A replay stops at a transaction it cannot apply, so the dry run lists that one last.
	handler := func(txn *RecoveredTxn) error {
		txns = append(txns, txn)
		return unknownOpIn(txn)
	}

	// On an error, txns holds the transactions read before it.
	err := scanJournal(region, handler, stats, nil, nil, false)
	return txns, stats, err
}

// ReservedUnused returns the blocks that reserve records whose intents have not
// completed hold, less those a later committed record used: a BlockUse, or an
// ExtentAdd whether or not its intent completed. A use logged before a reserve
// record is of an earlier occupant of the block and does not count. It also
// returns the sequence numbers of those reserve records.
func ReservedUnused(region *Region) (blocks, reserves []uint64, err error) {
	if !region.NeedsRecovery() {
		return nil, nil, nil
	}
	reserved := make(map[uint64]bool)
	use := func(used ...uint64) {
		for _, b := range used {
			delete(reserved, b)
		}
	}
	err = scanJournal(region, func(txn *RecoveredTxn) error {
		for _, e := range txn.Entries {
			switch e.Entry.OpType {
			case TxnOpBlockReserve:
				if txn.Completed {
					continue
				}
				if !slices.Contains(reserves, txn.Header.Seq) {
					reserves = append(reserves, txn.Header.Seq)
				}
				blocks, err := DeserializeBlockRuns(e.Payload)
				if err != nil {
					return err
				}
				for _, b := range blocks {
					reserved[b] = true
				}
			case TxnOpBlockUse:
				blocks, err := DeserializeBlockRuns(e.Payload)
				if err != nil {
					return err
				}
				use(blocks...)
			case TxnOpExtentAdd:
				p, err := DeserializeExtentAdd(e.Payload)
				if err != nil {
					return err
				}
				for i := range uint64(p.Length) {
					use(p.DiskBlock + i)
				}
			}
		}
		return nil
	}, &RecoveryStats{}, nil, nil, true)
	if err != nil {
		return nil, nil, err
	}
	for b := range reserved {
		blocks = append(blocks, b)
	}
	slices.Sort(blocks)
	return blocks, reserves, nil
}

// CompleteReserves marks reserve intents completed in a journal no node has
// open, so replay no longer frees their blocks. fsck calls it before it frees
// the blocks itself.
func CompleteReserves(region *Region, seqs []uint64) error {
	sb := region.Superblock()
	for _, seq := range seqs {
		if _, _, _, err := region.Append(func(next uint64) ([]byte, error) {
			return completionRecord(next, sb.NodeUUID, sb.NodeGeneration, seq)
		}); err != nil {
			return fmt.Errorf("complete reserve %d: %w", seq, err)
		}
	}
	return syncAppended(region)
}

// syncAppended makes records appended to a journal no node has open durable, and the tail that covers them.
func syncAppended(region *Region) error {
	if err := region.Sync(); err != nil {
		return err
	}
	if err := region.FlushSuperblock(); err != nil {
		return err
	}
	return region.Sync()
}

// Package lock implements distributed locking for GoClusterFS.
//
// Locks are stored on the shared block device. Each lock record is a row of
// claim slots, one per registry slot, and a node writes only its own slot (see
// slots.go). This allows coordination between cluster nodes without any
// external services.
//
// Lock Hierarchy (must acquire in this order to prevent deadlocks):
//
//	Level 0: Volume
//	Level 1: SnapshotRegistry
//	Level 2: Snapshot (by ID)
//	Level 3: Journal (per-node)
//	Level 4: RefCount Region
//	Level 5: Quota, the quota table's usage
//	Level 6: BlockBitmap
//	Level 7: SFBContainer
//	Level 8: Inode (by number)
//	Level 9: Extent, no longer taken
//	Level 10: InodeSector (by inode table sector), a leaf: no lock of another
//	type is taken while one is held. It is held around one sector's
//	read-modify-write, except that a rename takes the sectors of the inodes it
//	writes, in record order, before its journal commit and holds them to the end
//
// Each type has its own records, laid out in type order, and locks of one type
// are taken in record order. A goroutine's records then only go up, so waits
// between nodes cannot form a cycle, except through records a node adopts to
// replay a failed node's journal: the replay holds them until it ends and takes
// its own locks in journal order.
package lock

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/supporttools/GoClusterFS/internal/logging"
	"github.com/supporttools/GoClusterFS/internal/storage"
)

// getGoroutineID returns the current goroutine's ID.
// This is used for per-goroutine lock order tracking.
// Note: This is a common pattern for debugging/tracing, but should not be
// used for program logic beyond tracking/debugging.
func getGoroutineID() uint64 {
	b := make([]byte, 64)
	b = b[:runtime.Stack(b, false)]
	// Parse "goroutine 123 [...]"
	b = bytes.TrimPrefix(b, []byte("goroutine "))
	b = b[:bytes.IndexByte(b, ' ')]
	n, _ := strconv.ParseUint(string(b), 10, 64)
	return n
}

const (
	// MaxLocks is the maximum number of concurrent locks.
	MaxLocks = 1 << 20 // 1M locks

	// DefaultTimeout is the default lock acquisition timeout.
	DefaultTimeout = 30 * time.Second

	// FileIOTimeout is DefaultTimeout for a file I/O lock, whose holder keeps it
	// for a whole read or write request.
	FileIOTimeout = 5 * time.Minute

	// RetryBaseDelay is the initial retry delay.
	RetryBaseDelay = 10 * time.Millisecond

	// RetryMaxDelay is the maximum retry delay. It is short so a waiter polls at
	// least once while another node yields a record.
	RetryMaxDelay = 25 * time.Millisecond

	// CacheGrace is how long a node keeps a record after its last local holder
	// releases it, so the next local acquire needs no disk I/O. It is short
	// because an idle hold makes other nodes wait.
	CacheGrace = 10 * time.Millisecond

	// HoldTurn is how long a node keeps reusing a record it claimed from disk.
	// After that it releases and yields the record when its last holder lets
	// go, unless the record shows no other node waiting for it.
	HoldTurn = 250 * time.Millisecond

	// YieldGap is the least time a node leaves a record it yielded alone, so
	// another node polling for it sees it free.
	YieldGap = 2 * RetryMaxDelay

	// StaleThreshold is how old a claim slot must be for other nodes to ignore it.
	StaleThreshold = 15 * time.Second
)

// LockType identifies what kind of resource is being locked.
type LockType uint8

const (
	LockTypeVolume       LockType = 0
	LockTypeSnapshotReg  LockType = 1
	LockTypeSnapshot     LockType = 2
	LockTypeJournal      LockType = 3
	LockTypeRefCount     LockType = 4
	LockTypeQuota        LockType = 5
	LockTypeBlockBitmap  LockType = 6
	LockTypeSFBContainer LockType = 7
	LockTypeInode        LockType = 8
	// LockTypeExtent is no longer taken: the file I/O lock keeps writes apart. Its records stay in the layout.
	LockTypeExtent      LockType = 9
	LockTypeInodeSector LockType = 10
	// LockTypeFileIO covers one file's data for a whole read or write request. It ranks before every other type.
	LockTypeFileIO LockType = 11
	// LockTypeFlock records hold flock(2) locks, in slots of their own format; Flock takes them, Acquire does not.
	LockTypeFlock LockType = 12
)

// LockMode indicates shared (read) or exclusive (write) access.
type LockMode uint8

const (
	LockModeNone      LockMode = 0
	LockModeShared    LockMode = 1 // Multiple readers allowed
	LockModeExclusive LockMode = 2 // Single writer, no readers

	// modeWaiting marks the slot of a node that lost a claim to a lower slot and
	// still wants the record. It conflicts with no claim.
	modeWaiting LockMode = 3
)

// OnAcquireFunc is called when a lock is successfully acquired.
// This is used to trigger cache invalidation - the cache manager
// registers a callback to invalidate cached data when locks are acquired.
// Parameters: lockType identifies the resource type, resourceID identifies
// the specific resource (e.g., inode number), mode indicates shared/exclusive.
type OnAcquireFunc func(lockType LockType, resourceID uint64, mode LockMode)

// Manager handles distributed lock operations.
type Manager struct {
	mu        sync.Mutex
	dev       *storage.Device
	offset    uint64   // Lock region offset on device
	size      uint64   // Lock region size
	nodeUUID  [16]byte // This node's UUID
	nodeSlot  int      // This node's slot
	heldLocks map[lockKey]*heldLock

	// Several keys can hash to one record; the record stays held until the last key is released.
	records map[uint64]*heldRecord
	// gates serialize this node's on-disk operations per record.
	gates map[uint64]*sync.Mutex
	// yielded holds when this node gave up each record it now leaves to waiting nodes.
	yielded map[uint64]time.Time
	// contested holds when this node, in its current run of claims on a record,
	// first saw another node's waiting mark there.
	contested map[uint64]time.Time
	// claims tracks the Acquire calls waiting for a record this node does not hold.
	claims map[uint64]*pendingClaim
	// retrying counts, by goroutine, the Retrying calls it is inside.
	retrying map[uint64]int
	// unreleased holds records whose slot this node failed to clear; the watcher clears them again.
	unreleased map[uint64]bool
	// adopted maps each record AdoptOwner kept to the dead nodes' slots it kept it in, and their nodes. A replayer that
	// died after taking a record it had adopted leaves claims in two dead slots, and one node may replay both.
	adopted map[uint64]map[int][16]byte
	// ownerView, when set, says which node holds each registry slot.
	ownerView OwnerView
	// tornSince is when this node first read each slot that fails its checksum
	// with the bytes it has now.
	tornMu    sync.Mutex
	tornSince map[slotRef]tornSighting
	tornCount atomic.Int32
	// slotWrite, when a test sets it, replaces the device write of a slot.
	slotWrite func(buf []byte, offset int64) (int, error)
	// rowRead, when a test sets it, replaces the device read of a row.
	rowRead func(buf []byte, offset int64) (int, error)
	// flocks holds this node's entries in each flock record, as its slot there holds them.
	flocks map[uint64]map[FlockKey]flockEntry
	// flocksUnwritten holds flock records whose slot write failed; the watcher writes them again.
	flocksUnwritten map[uint64]bool
	// flockWake has a channel per flock record that FlockChanged closes to wake waiters.
	flockWake map[uint64]chan struct{}
	// flockHint tells peers a flock record changed.
	flockHint func(recordID uint64)
	// stopWatch and watchDone run the long-hold watcher between Start and Stop.
	stopWatch, watchDone chan struct{}

	// Callback for cache invalidation
	onAcquire OnAcquireFunc

	waiting atomic.Int64
	timing  timings

	slotWrites, rowReads, conflicts, waits, deferred atomic.Uint64
	// claimTimes is a histogram of the time from a claim's slot write to the end of its row read.
	claimTimes   [numTimeBuckets]atomic.Uint64
	maxClaimTime atomic.Int64
	acquires     [numLockTypes]acquireCounts
}

// Stats counts this node's lock activity. Claim slots need no hint cache, so
// the hint fields stay zero.
type Stats struct {
	Held          int // lock keys this node holds
	Waiting       int // Acquire calls whose first attempt found the lock taken
	HintCacheSize int
	HintHits      uint64
	HintMisses    uint64
	Types         []TypeStats // lock types this node has acquired or waited for
}

// TypeStats counts one lock type's acquires on this node since it started.
type TypeStats struct {
	Name     string
	Acquires uint64        // acquires served
	Blocked  uint64        // acquires whose first try found the lock taken, served or not
	Wait     time.Duration // time the blocked acquires spent in Acquire
	Failed   uint64        // acquires that gave up with an error, such as a timeout or a failed node's lapsed replay
}

var typeNames = [numLockTypes]string{
	LockTypeVolume:       "volume",
	LockTypeSnapshotReg:  "snapshot_registry",
	LockTypeSnapshot:     "snapshot",
	LockTypeJournal:      "journal",
	LockTypeRefCount:     "refcount",
	LockTypeQuota:        "quota",
	LockTypeBlockBitmap:  "bitmap",
	LockTypeSFBContainer: "sfb_container",
	LockTypeInode:        "inode",
	LockTypeExtent:       "extent",
	LockTypeInodeSector:  "inode_sector",
	LockTypeFileIO:       "file_io",
	LockTypeFlock:        "flock",
}

type lockKey struct {
	Type       LockType
	ResourceID uint64
}

type heldLock struct {
	Mode       LockMode
	RecordID   uint64         // Position in lock region
	refCount   int            // Number of goroutines from this node holding the lock
	goroutines map[uint64]int // Goroutine ID -> reference count for that goroutine
}

type heldRecord struct {
	mode    LockMode
	keys    int
	since   time.Time // when this node claimed the record
	turn    time.Time // when this node's current turn on the record began
	renewed time.Time // when this node last wrote its slot
	// cacheGen identifies the current cached period; keys == 0 means cached.
	cacheGen uint64
	// warnedLong is set once this hold was logged as held too long.
	warnedLong bool
}

// pendingClaim counts the local Acquire calls waiting for a record. When
// written is set, this node's slot holds a claim in mode that it has not won yet;
// when marked is set, it holds a waiting mark. behindLower means the last claim
// lost to a lower slot.
type pendingClaim struct {
	waiters     int
	mode        LockMode
	written     time.Time
	marked      time.Time
	behindLower bool
}

func covers(held, want LockMode) bool {
	return held == LockModeExclusive || held == want
}

// timings are a manager's timing settings. Tests shorten them on the manager
// they test, before using it, so no test changes what another test's timers read.
type timings struct {
	cacheGrace, holdTurn, yieldGap time.Duration
	// minTurn is how long a node keeps a new claim before another node's
	// long wait can end its turn, so the requests of one operation, such as a
	// truncate and a write, go through together.
	minTurn time.Duration
	// renewAfter is the age of a slot after which this node writes it again
	// before relying on it, so other nodes never see a slot in use as stale.
	renewAfter time.Duration
	// acquireTimeout is how long Acquire waits at most.
	acquireTimeout time.Duration
	// fileIOTimeout is acquireTimeout for a file I/O lock.
	fileIOTimeout time.Duration
	// tornExpiry is how long a slot must keep failing its checksum before other
	// nodes ignore it. A live node rewrites its slot within renewAfter.
	tornExpiry time.Duration
	// longHold is how long a node holds a record before it warns that the hold
	// may have leaked. Under an owner view a claim never goes stale, so a hold
	// that is never released lasts until unmount.
	longHold time.Duration
	// releaseRetry is how often the watcher clears again a slot whose release
	// write failed. Other nodes wait for the record until it is cleared.
	releaseRetry time.Duration
	// flockPoll is how often a flock waiter rereads the slots in its way.
	flockPoll time.Duration
}

func defaultTimings() timings {
	return timings{
		cacheGrace:     CacheGrace,
		holdTurn:       HoldTurn,
		yieldGap:       YieldGap,
		minTurn:        YieldGap,
		renewAfter:     StaleThreshold / 3,
		acquireTimeout: DefaultTimeout,
		fileIOTimeout:  FileIOTimeout,
		tornExpiry:     StaleThreshold,
		longHold:       time.Minute,
		releaseRetry:   time.Second,
		flockPoll:      FlockPoll,
	}
}

// releaseParallelism is how many kept records ReleaseCached frees at once.
const releaseParallelism = 8

// age is the time since t. It takes the larger of the monotonic and wall-clock
// ages, so a pause that stops one clock still counts.
func age(t time.Time) time.Duration {
	return max(time.Since(t), time.Now().Round(0).Sub(t.Round(0)))
}

// Errors
var (
	ErrLockTimeout  = errors.New("lock acquisition timed out")
	ErrLockHeld     = errors.New("lock already held by another node")
	ErrNotLockOwner = errors.New("not the lock owner")
	ErrDeadlockRisk = errors.New("lock order violation would cause deadlock")
)

// NewManager creates a new lock manager.
func NewManager(dev *storage.Device, offset, size uint64, nodeUUID [16]byte, nodeSlot int) *Manager {
	return &Manager{
		dev:        dev,
		offset:     offset,
		size:       size,
		nodeUUID:   nodeUUID,
		nodeSlot:   nodeSlot,
		heldLocks:  make(map[lockKey]*heldLock),
		records:    make(map[uint64]*heldRecord),
		gates:      make(map[uint64]*sync.Mutex),
		yielded:    make(map[uint64]time.Time),
		contested:  make(map[uint64]time.Time),
		claims:     make(map[uint64]*pendingClaim),
		retrying:   make(map[uint64]int),
		adopted:    make(map[uint64]map[int][16]byte),
		unreleased: make(map[uint64]bool),

		flocks:          make(map[uint64]map[FlockKey]flockEntry),
		flocksUnwritten: make(map[uint64]bool),
		flockWake:       make(map[uint64]chan struct{}),
		tornSince:       make(map[slotRef]tornSighting),
		timing:          defaultTimings(),
	}
}

// SetOnAcquire registers a callback that is invoked when a lock is acquired.
// This is typically used by the cache manager to invalidate cached data
// when acquiring locks, ensuring fresh data is read from disk.
//
// Only exclusive lock acquisitions trigger invalidation since shared locks
// don't modify data.
func (m *Manager) SetOnAcquire(fn OnAcquireFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onAcquire = fn
}

// Stats returns this node's lock counts.
func (m *Manager) Stats() Stats {
	m.mu.Lock()
	held := len(m.heldLocks)
	m.mu.Unlock()
	stats := Stats{Held: held, Waiting: int(m.waiting.Load())}
	for typ := range m.acquires {
		c := &m.acquires[typ]
		ts := TypeStats{
			Name:     typeNames[typ],
			Acquires: c.held.Load() + c.joined.Load() + c.cached.Load() + c.claimed.Load(),
			Blocked:  c.blocked.Load(),
			Wait:     time.Duration(c.waitNanos.Load()),
			Failed:   c.failed.Load(),
		}
		if ts.Acquires > 0 || ts.Blocked > 0 || ts.Failed > 0 {
			stats.Types = append(stats.Types, ts)
		}
	}
	return stats
}

const numLockTypes = int(LockTypeFlock) + 1

// layoutRows is how many records a volume's lock region has; typeRows divides them among the types.
const layoutRows = 256

// typeRows is each type's share of the records, by how many keys of the type nodes hold at once.
var typeRows = [numLockTypes]uint64{
	LockTypeVolume:       1,
	LockTypeSnapshotReg:  1,
	LockTypeSnapshot:     1,
	LockTypeJournal:      1,
	LockTypeRefCount:     1,
	LockTypeQuota:        1,
	LockTypeBlockBitmap:  1,
	LockTypeSFBContainer: 1,
	LockTypeInode:        112,
	LockTypeExtent:       65,
	LockTypeInodeSector:  16,
	LockTypeFileIO:       39,
	LockTypeFlock:        16,
}

// preFlockRows is typeRows of the builds before flock records.
var preFlockRows = []uint64{1, 1, 1, 1, 1, 1, 1, 1, 128, 65, 16, 39}

// LayoutID identifies how lock keys map to records. Nodes whose IDs differ do
// not exclude each other.
func LayoutID() uint32 {
	return layoutID(typeRows[:])
}

// PreFlockLayoutID is the LayoutID of the builds before flock records, whose
// flocks hold only on their own node.
func PreFlockLayoutID() uint32 {
	return layoutID(preFlockRows)
}

func layoutID(rows []uint64) uint32 {
	buf := binary.LittleEndian.AppendUint64(nil, layoutRows)
	for _, n := range rows {
		buf = binary.LittleEndian.AppendUint64(buf, n)
	}
	return storage.CRC32C(buf)
}

var typeFirstRow = func() (first [numLockTypes]uint64) {
	for t := 1; t < numLockTypes; t++ {
		first[t] = first[t-1] + typeRows[t-1]
	}
	return first
}()

// acquireCounts says how one lock type's acquires on this node were served:
// a key this node already held, a join of a held record, a cached record, a
// claim won on disk. retries counts tries that found the lock taken, blocked
// the acquires that had at least one, waitNanos their time in Acquire, and
// failed the acquires that returned an error.
type acquireCounts struct {
	held, joined, cached, claimed, retries, blocked, waitNanos, failed atomic.Uint64
}

func (m *Manager) countAcquire(lockType LockType, pick func(*acquireCounts) *atomic.Uint64) {
	if int(lockType) < numLockTypes {
		pick(&m.acquires[lockType]).Add(1)
	}
}

func (m *Manager) countBlocked(lockType LockType, wait time.Duration) {
	if int(lockType) < numLockTypes {
		m.acquires[lockType].blocked.Add(1)
		m.acquires[lockType].waitNanos.Add(uint64(wait))
	}
}

// Claim time histogram buckets grow by 20% from 10µs; the last one holds the rest.
const (
	numTimeBuckets = 71
	firstTimeBound = 10 * time.Microsecond
	timeGrowth     = 1.2
)

func timeBound(i int) time.Duration {
	return time.Duration(float64(firstTimeBound) * math.Pow(timeGrowth, float64(i)))
}

func (m *Manager) recordClaimTime(d time.Duration) {
	i := 0
	if d > firstTimeBound {
		i = min(int(math.Ceil(math.Log(float64(d)/float64(firstTimeBound))/math.Log(timeGrowth))), numTimeBuckets-1)
	}
	m.claimTimes[i].Add(1)
	for {
		cur := m.maxClaimTime.Load()
		if int64(d) <= cur || m.maxClaimTime.CompareAndSwap(cur, int64(d)) {
			return
		}
	}
}

// LogStats logs how this node's acquires were served, how often claims
// collided, and how long claims took.
func (m *Manager) LogStats() {
	log.Printf("lock: %d slot writes, %d row reads; %d claims lost to a lower slot, %d kept to wait, %d tries waited for a lower slot",
		m.slotWrites.Load(), m.rowReads.Load(), m.conflicts.Load(), m.waits.Load(), m.deferred.Load())
	for typ := range m.acquires {
		c := &m.acquires[typ]
		counts := []uint64{c.held.Load(), c.joined.Load(), c.cached.Load(), c.claimed.Load(), c.retries.Load()}
		if slices.Max(counts) > 0 {
			log.Printf("lock: type %d acquires: held=%d joined=%d cached=%d claimed=%d retries=%d",
				typ, counts[0], counts[1], counts[2], counts[3], counts[4])
		}
	}
	var times strings.Builder
	for i := range m.claimTimes {
		if n := m.claimTimes[i].Load(); n > 0 {
			fmt.Fprintf(&times, " %d:%d", timeBound(i).Microseconds(), n)
		}
	}
	log.Printf("lock: claim times (us upper bound:count):%s max=%dus", times.String(), time.Duration(m.maxClaimTime.Load()).Microseconds())
}

// Acquire attempts to acquire a lock with the given parameters. It blocks until
// the lock is acquired, the context ends, a live holder keeps it for
// DefaultTimeout (FileIOTimeout for a file I/O lock), or the journal replay of
// a failed holder fails. A goroutine that already holds a lock also gives up
// after DefaultTimeout of waiting for a failed holder, since that holder's
// replay may need the lock it holds.
//
// Same-node reference counting: When multiple goroutines from the same node
// need the same lock, the first goroutine acquires the distributed lock and
// subsequent goroutines increment a local reference count. This allows
// concurrent FUSE operations from the same node to share locks efficiently
// while still providing cross-node serialization.
//
// Exclusive therefore means exclusive per node: it never keeps two goroutines
// on this node apart, so a caller that changes shared state needs its own local
// lock for that.
//
// Resources that hash to the same record share it: a node holding the record
// for one resource excludes other nodes from every resource in that record.
//
// A goroutine must not hold a lock while it waits for another goroutine that
// needs the same record. Once the hold's turn is over, that goroutine cannot
// join it, and both wait until the timeout.
func (m *Manager) Acquire(ctx context.Context, lockType LockType, resourceID uint64, mode LockMode) error {
	return m.acquire(ctx, getGoroutineID(), lockType, resourceID, mode)
}

// Owner holds locks in place of a goroutine. NewOwner makes one.
type Owner uint64

var lastOwner atomic.Uint64

// NewOwner returns an owner that no goroutine and no other owner uses.
func NewOwner() Owner {
	return Owner(1<<63 | lastOwner.Add(1))
}

// AcquireAs is Acquire for owner instead of the calling goroutine, which saves
// reading the goroutine's ID from its stack: tens of microseconds on a deep
// one. Lock order is checked among owner's locks only. Release with ReleaseAs.
func (m *Manager) AcquireAs(ctx context.Context, owner Owner, lockType LockType, resourceID uint64, mode LockMode) error {
	return m.acquire(ctx, uint64(owner), lockType, resourceID, mode)
}

func (m *Manager) acquire(ctx context.Context, gid uint64, lockType LockType, resourceID uint64, mode LockMode) (err error) {
	if int(lockType) >= numLockTypes || lockType == LockTypeFlock {
		return fmt.Errorf("lock: Acquire cannot take lock type %d", lockType)
	}
	defer func() {
		if err != nil {
			m.countAcquire(lockType, func(c *acquireCounts) *atomic.Uint64 { return &c.failed })
		}
	}()
	key := lockKey{Type: lockType, ResourceID: resourceID}
	recordID := m.hashToRecord(lockType, resourceID)

	m.mu.Lock()
	if m.reuseHeldKeyLocked(key, mode, gid) {
		m.mu.Unlock()
		m.countAcquire(lockType, func(c *acquireCounts) *atomic.Uint64 { return &c.held })
		return nil
	}
	if !m.holdsKeyLocked(key, mode, gid) {
		if err := m.checkLockOrder(key, recordID, gid); err != nil {
			m.mu.Unlock()
			return err
		}
	}
	// A goroutine holding other locks may hold one a failed node's replay needs.
	nested := m.goroutineHoldsAnyLocked(gid)
	retryable := isRetryable(ctx) || m.retrying[gid] > 0
	m.addClaimWaiterLocked(recordID)
	m.mu.Unlock()
	defer m.dropClaimWaiter(recordID)
	replay := isReplay(ctx)

	retryCount := 0
	startTime := time.Now()
	defer func() {
		if retryCount > 0 {
			m.countBlocked(lockType, time.Since(startTime))
		}
	}()
	var liveWait time.Duration
	var lastFailingLog time.Time
	limit, nextLiveLog := m.timing.acquireTimeout, m.timing.acquireTimeout
	if lockType == LockTypeFileIO {
		limit = m.timing.fileIOTimeout
	}

	// Retry loop with exponential backoff
	delay := RetryBaseDelay
	for {
		// Always attempt acquire first, then check context after failure
		// This ensures we try at least once even if context is nearly expired
		tryStart := time.Now()
		held, added, by, err := m.attemptAcquire(key, recordID, mode, gid, time.Since(startTime))
		if err != nil {
			logging.Debugf("lock.Acquire: type=%d res=%d - attempt error: %v", lockType, resourceID, err)
			return err
		}
		if held {
			logging.Debugf("lock.Acquire: type=%d res=%d - acquired (retries=%d, dur=%v, gid=%d)", lockType, resourceID, retryCount, time.Since(startTime), gid)

			// Trigger cache invalidation callback for exclusive locks.
			// We do this before returning so the caller reads fresh data.
			// Only exclusive locks trigger invalidation since shared locks
			// are for reading and can safely use cached values.
			m.mu.Lock()
			onAcquire := m.onAcquire
			m.mu.Unlock()
			if added && onAcquire != nil && mode == LockModeExclusive {
				onAcquire(lockType, resourceID, mode)
			}
			return nil
		}

		retryCount++
		m.countAcquire(lockType, func(c *acquireCounts) *atomic.Uint64 { return &c.retries })
		if retryCount == 1 {
			m.waiting.Add(1)
			defer m.waiting.Add(-1)
		}

		failingWhileNested := by.failing() && nested && !replay
		if failingWhileNested && retryable {
			return m.giveUp(ErrReplayBlocked, lockType, resourceID, mode, startTime, fmt.Sprintf(
				"record %d is held by node %x (slot %d), which is failing or being recovered; releasing the other locks held here",
				recordID, by.occupant[:8], by.slot))
		}
		if by.state == OwnerLost {
			return m.giveUp(ErrLockTimeout, lockType, resourceID, mode, startTime, fmt.Sprintf(
				"the journal replay of node %x (slot %d), which holds record %d, failed or was abandoned", by.occupant[:8], by.slot, recordID))
		}
		if by.failing() && time.Since(lastFailingLog) >= m.timing.acquireTimeout {
			lastFailingLog = time.Now()
			log.Printf("[WARN] lock: type=%d res=%d mode=%d has waited %v for node %x (slot %d), which holds it and is failing or being recovered; waiting until its journal replay ends",
				lockType, resourceID, mode, time.Since(startTime).Round(time.Millisecond), by.occupant[:8], by.slot)
		}

		// Check context cancellation, but allow at least 3 retries. A wait gives
		// up after limit of waiting for live holders, or for failing ones while
		// this goroutine holds other locks; a replay's wait never does. A file I/O
		// wait holds no other lock, so its longer limit only bounds a leaked hold.
		if retryCount >= 3 && (ctx.Err() != nil || !replay && liveWait > limit) {
			if failingWhileNested {
				return m.giveUp(ErrReplayBlocked, lockType, resourceID, mode, startTime, fmt.Sprintf(
					"this goroutine holds other locks, and record %d is held by node %x (slot %d), which is failing or being recovered and whose replay may need one of them",
					recordID, by.occupant[:8], by.slot))
			}
			return m.giveUp(ErrLockTimeout, lockType, resourceID, mode, startTime, fmt.Sprintf("record %d %s", recordID, m.describeHolder(recordID)))
		}
		if limit > m.timing.acquireTimeout && liveWait >= nextLiveLog {
			nextLiveLog += m.timing.acquireTimeout
			log.Printf("[WARN] lock: type=%d res=%d mode=%d has waited %v for live holders and gives up after %v: record %d %s",
				lockType, resourceID, mode, liveWait.Round(time.Millisecond), limit, recordID, m.describeHolder(recordID))
		}

		// Add jitter to prevent thundering herd
		jitter := time.Duration(rand.Int63n(int64(delay / 2)))
		time.Sleep(delay + jitter)
		if !by.failing() || nested {
			liveWait += time.Since(tryStart)
		}

		// Exponential backoff
		delay *= 2
		if delay > RetryMaxDelay {
			delay = RetryMaxDelay
		}
	}
}

// attemptAcquire makes one acquisition attempt. added reports whether this
// call registered the key rather than joining another goroutine's hold.
//
// A key joins this node's hold on its record when the hold's mode covers the
// request. An exclusive request waits for this node's own readers, and once a
// hold's turn is over a new request waits for this node's holders to drain, so
// callers must not hold a local mutex across Acquire that those holders may
// need. A request from a goroutine that holds other locks stops waiting for the
// drain after another turn, so two goroutines cannot wait on each other's records.
func (m *Manager) attemptAcquire(key lockKey, recordID uint64, mode LockMode, gid uint64, waited time.Duration) (held, added bool, by blocker, err error) {
	gate := m.recordGate(recordID)
	gate.Lock()
	defer gate.Unlock()
	yield := m.renewIdleTurn(recordID)

	m.mu.Lock()
	if rec, ok := m.records[recordID]; ok && rec.keys == 0 && (!covers(rec.mode, mode) || age(rec.renewed) > m.timing.renewAfter) {
		// A cached hold too weak for this request, or old enough that another node
		// may soon ignore it as stale, is claimed afresh over this node's slot.
		delete(m.records, recordID)
	}
	if rec, ok := m.records[recordID]; ok {
		if !covers(rec.mode, mode) {
			selfDeadlock := m.goroutineHoldsRecordLocked(recordID, gid)
			m.mu.Unlock()
			if selfDeadlock {
				return false, false, blocker{}, fmt.Errorf("%w: cannot upgrade a shared lock to exclusive", ErrDeadlockRisk)
			}
			return false, false, blocker{}, nil
		}
		if yield && !m.goroutineHoldsRecordLocked(recordID, gid) &&
			(waited < m.timing.holdTurn || !m.goroutineHoldsAnyLocked(gid)) {
			if rec.keys > 0 {
				m.mu.Unlock()
				return false, false, blocker{}, nil
			}
			m.endTurnLocked(recordID)
			m.mu.Unlock()
			return false, false, blocker{}, m.releaseRecord(recordID)
		}
		renew := age(rec.renewed) > m.timing.renewAfter
		m.mu.Unlock()
		if renew {
			if err := m.renewRecord(recordID, key, rec); err != nil {
				return false, false, blocker{}, err
			}
		}
		m.mu.Lock()
		if held, ok := m.heldLocks[key]; ok {
			held.refCount++
			held.goroutines[gid]++
			m.mu.Unlock()
			m.countAcquire(key.Type, func(c *acquireCounts) *atomic.Uint64 { return &c.held })
			return true, false, blocker{}, nil
		}
		if rec.keys == 0 {
			m.countAcquire(key.Type, func(c *acquireCounts) *atomic.Uint64 { return &c.cached })
		} else {
			m.countAcquire(key.Type, func(c *acquireCounts) *atomic.Uint64 { return &c.joined })
		}
		rec.keys++
		m.addHeldKeyLocked(key, recordID, mode, gid)
		m.mu.Unlock()
		return true, true, blocker{}, nil
	}
	yieldedAt, yielding := m.yielded[recordID]
	m.mu.Unlock()
	if yielding {
		if leave, err := m.stillYielding(recordID, mode, yieldedAt); leave || err != nil {
			return false, false, blocker{}, err
		}
	}

	written, won, by, err := m.claim(recordID, key, mode, waited < 2*m.timing.holdTurn)
	if err != nil || !won {
		return false, false, by, err
	}
	m.countAcquire(key.Type, func(c *acquireCounts) *atomic.Uint64 { return &c.claimed })

	m.mu.Lock()
	now := time.Now()
	m.records[recordID] = &heldRecord{mode: mode, keys: 1, since: now, turn: now, renewed: written}
	m.addHeldKeyLocked(key, recordID, mode, gid)
	m.mu.Unlock()
	return true, true, blocker{}, nil
}

// giveUp logs why an Acquire stopped waiting and returns err with that
// reason, so callers can tell who holds the lock.
func (m *Manager) giveUp(err error, lockType LockType, resourceID uint64, mode LockMode, start time.Time, reason string) error {
	log.Printf("[WARN] lock: gave up waiting for type=%d res=%d mode=%d after %v: %s",
		lockType, resourceID, mode, time.Since(start).Round(time.Millisecond), reason)
	if err == ErrReplayBlocked {
		return &ReplayBlockedError{Type: lockType, Resource: resourceID, Mode: mode, reason: reason}
	}
	return fmt.Errorf("%w: %s", err, reason)
}

// Retrying runs fn with the calling goroutine marked, as Retryable marks a context, as one that releases its locks
// and retries on ErrReplayBlocked. It reaches lock waits that take no context, such as an inode table sector's.
func (m *Manager) Retrying(fn func() error) error {
	gid := getGoroutineID()
	m.mu.Lock()
	m.retrying[gid]++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		if m.retrying[gid]--; m.retrying[gid] == 0 {
			delete(m.retrying, gid)
		}
		m.mu.Unlock()
	}()
	return fn()
}

// UntilReplayed runs op and, each time op gives up on a lock a failing node holds while it holds other locks, waits
// for that node's replay to end and runs op again. A caller that holds a lock gets op's error instead, since the
// replay may need that lock. op must write nothing before its lock waits and recheck under its locks what it read
// before, so running it again is safe even after a journal commit.
func (m *Manager) UntilReplayed(ctx context.Context, op func() error) error {
	m.mu.Lock()
	holding := m.goroutineHoldsAnyLocked(getGoroutineID())
	m.mu.Unlock()
	if holding {
		return op()
	}
	for {
		err := m.Retrying(op)
		if !errors.Is(err, ErrReplayBlocked) || !m.WaitOutReplay(ctx, err) {
			return err
		}
	}
}

// WaitOutReplay waits for the lock err gave up on, an ErrReplayBlocked, until its failing holder's replay ends, and
// reports whether the caller may retry. The calling goroutine must hold no lock, or the replay could wait for it.
func (m *Manager) WaitOutReplay(ctx context.Context, err error) bool {
	var blocked *ReplayBlockedError
	if !errors.As(err, &blocked) {
		return false
	}
	m.mu.Lock()
	holding := m.goroutineHoldsAnyLocked(getGoroutineID())
	m.mu.Unlock()
	if holding {
		log.Printf("[WARN] lock: not waiting out the replay that holds type=%d res=%d: this goroutine still holds other locks", blocked.Type, blocked.Resource)
		return false
	}
	owner := NewOwner()
	if err := m.AcquireAs(ctx, owner, blocked.Type, blocked.Resource, blocked.Mode); err != nil {
		log.Printf("[WARN] lock: waiting out the replay that holds type=%d res=%d failed: %v", blocked.Type, blocked.Resource, err)
		return false
	}
	if err := m.ReleaseAs(owner, blocked.Type, blocked.Resource); err != nil {
		log.Printf("[WARN] lock: releasing type=%d res=%d after waiting out a replay failed: %v", blocked.Type, blocked.Resource, err)
	}
	return true
}

// turnOverLocked reports whether this node has had its turn on recordID: its
// turn on the record lasted holdTurn, or it has kept claiming the record again
// for holdTurn since it saw another node waiting and has held this claim for minTurn.
func (m *Manager) turnOverLocked(recordID uint64, rec *heldRecord) bool {
	return age(rec.turn) > m.timing.holdTurn || m.contestedTooLongLocked(recordID) && age(rec.turn) > m.timing.minTurn
}

// contestedTooLongLocked reports whether this node has kept claiming recordID
// again for holdTurn since it saw another node waiting.
func (m *Manager) contestedTooLongLocked(recordID uint64) bool {
	seen, waited := m.contested[recordID]
	return waited && age(seen) > m.timing.holdTurn
}

// renewIdleTurn reports whether this node must give recordID up: its turn is
// over and its row shows another node waiting, a claim that conflicts with this
// node's hold or a live mark, or the row cannot be read. With nobody waiting it
// starts a new turn instead, since giving the record up would only make this
// node wait yieldGap. A node that starts waiting after the row read waits one
// more turn. Callers act on its answer only, so a turn that runs out after its
// check does not end with nobody waiting. It runs under the record gate.
func (m *Manager) renewIdleTurn(recordID uint64) (yield bool) {
	m.mu.Lock()
	rec, ok := m.records[recordID]
	over := ok && m.turnOverLocked(recordID, rec)
	ignore := m.adoptedSlotsLocked(recordID)
	m.mu.Unlock()
	if !over {
		return false
	}
	row, err := m.readRow(recordID)
	if err != nil {
		return true
	}
	if conflict, _, _ := m.rowConflicts(recordID, row, rec.mode, ignore); conflict || m.othersWaiting(row) {
		return true
	}
	m.mu.Lock()
	if m.records[recordID] == rec {
		rec.turn = time.Now()
		delete(m.contested, recordID)
	}
	m.mu.Unlock()
	return false
}

// endTurnLocked drops this node's hold on recordID, which the caller releases
// on disk, and leaves the record to waiting nodes, as stillYielding says.
func (m *Manager) endTurnLocked(recordID uint64) {
	delete(m.records, recordID)
	delete(m.contested, recordID)
	m.yielded[recordID] = time.Now()
}

// stillYielding reports whether this node, which gave up recordID at yieldedAt,
// must still leave it to other nodes before it claims it in mode: for yieldGap,
// then for at most holdTurn while a live node waits there or has a claim that
// conflicts with mode. A fixed gap was not enough: on slow storage a waiter's
// claim outlasted it, and this node, claiming again, won every time it was in
// the lower slot. It runs under the record gate.
func (m *Manager) stillYielding(recordID uint64, mode LockMode, yieldedAt time.Time) (bool, error) {
	if age(yieldedAt) < m.timing.yieldGap {
		return true, nil
	}
	if age(yieldedAt) < m.timing.holdTurn {
		row, err := m.readRow(recordID)
		if err != nil {
			return false, err
		}
		m.mu.Lock()
		ignore := m.adoptedSlotsLocked(recordID)
		m.mu.Unlock()
		if conflict, _, _ := m.rowConflicts(recordID, row, mode, ignore); conflict || m.othersWaiting(row) {
			return true, nil
		}
	}
	m.mu.Lock()
	if m.yielded[recordID].Equal(yieldedAt) {
		delete(m.yielded, recordID)
	}
	m.mu.Unlock()
	return false, nil
}

func (m *Manager) reuseHeldKeyLocked(key lockKey, mode LockMode, gid uint64) bool {
	held, ok := m.heldLocks[key]
	if !ok {
		return false
	}
	rec := m.records[held.RecordID]
	if !covers(rec.mode, mode) || age(rec.renewed) > m.timing.renewAfter {
		return false
	}
	if m.turnOverLocked(held.RecordID, rec) && !m.goroutineHoldsRecordLocked(held.RecordID, gid) {
		return false
	}
	held.refCount++
	held.goroutines[gid]++
	return true
}

func (m *Manager) addHeldKeyLocked(key lockKey, recordID uint64, mode LockMode, gid uint64) {
	m.heldLocks[key] = &heldLock{
		Mode:       mode,
		RecordID:   recordID,
		refCount:   1,
		goroutines: map[uint64]int{gid: 1},
	}
}

// goroutineHoldsAnyLocked reports whether gid holds a lock that another wait
// or a journal replay may need: any but a file I/O lock, which ranks first and
// which replays never take.
func (m *Manager) goroutineHoldsAnyLocked(gid uint64) bool {
	for key, held := range m.heldLocks {
		if key.Type != LockTypeFileIO && held.goroutines[gid] > 0 {
			return true
		}
	}
	return false
}

func (m *Manager) goroutineHoldsRecordLocked(recordID uint64, gid uint64) bool {
	for _, held := range m.heldLocks {
		if held.RecordID == recordID && held.goroutines[gid] > 0 {
			return true
		}
	}
	return false
}

func (m *Manager) recordGate(recordID uint64) *sync.Mutex {
	m.mu.Lock()
	defer m.mu.Unlock()
	gate, ok := m.gates[recordID]
	if !ok {
		gate = &sync.Mutex{}
		m.gates[recordID] = gate
	}
	return gate
}

// Release releases a held lock.
// With reference counting, this decrements the local count and only releases
// the distributed lock when the last goroutine releases.
func (m *Manager) Release(lockType LockType, resourceID uint64) error {
	return m.release(getGoroutineID(), lockType, resourceID)
}

// ReleaseAs releases a lock AcquireAs took for owner.
func (m *Manager) ReleaseAs(owner Owner, lockType LockType, resourceID uint64) error {
	return m.release(uint64(owner), lockType, resourceID)
}

func (m *Manager) release(gid uint64, lockType LockType, resourceID uint64) error {
	key := lockKey{Type: lockType, ResourceID: resourceID}

	m.mu.Lock()
	held, ok := m.heldLocks[key]
	if !ok {
		logging.Debugf("lock.Release: type=%d res=%d gid=%d - NOT FOUND in heldLocks!", lockType, resourceID, gid)
		m.mu.Unlock()
		return ErrNotLockOwner
	}

	held.goroutines[gid]--
	if held.goroutines[gid] <= 0 {
		delete(held.goroutines, gid)
	}

	// Decrement overall reference count
	held.refCount--
	if held.refCount > 0 {
		m.mu.Unlock()
		return nil
	}

	delete(m.heldLocks, key)
	recordID := held.RecordID
	m.mu.Unlock()

	err := m.dropRecordKey(recordID)
	if err != nil {
		logging.Debugf("lock.Release: type=%d res=%d - release error: %v", lockType, resourceID, err)
	}
	return err
}

func (m *Manager) dropRecordKey(recordID uint64) error {
	gate := m.recordGate(recordID)
	gate.Lock()
	defer gate.Unlock()
	yield := m.renewIdleTurn(recordID)

	m.mu.Lock()
	rec, ok := m.records[recordID]
	if !ok {
		m.mu.Unlock()
		return ErrNotLockOwner
	}
	rec.keys--
	if rec.keys > 0 {
		m.mu.Unlock()
		return nil
	}
	if yield {
		m.endTurnLocked(recordID)
		m.mu.Unlock()
		return m.releaseRecord(recordID)
	}
	rec.cacheGen++
	gen := rec.cacheGen
	m.mu.Unlock()

	time.AfterFunc(m.timing.cacheGrace, func() { m.expireCached(recordID, gen) })
	return nil
}

// expireCached releases a cached hold on disk unless a key joined it again.
func (m *Manager) expireCached(recordID uint64, gen uint64) {
	gate := m.recordGate(recordID)
	gate.Lock()
	defer gate.Unlock()
	yield := m.renewIdleTurn(recordID)

	m.mu.Lock()
	rec, ok := m.records[recordID]
	if !ok || rec.keys > 0 || rec.cacheGen != gen {
		m.mu.Unlock()
		return
	}
	// A hold that ends while another node has waited long yields, however new.
	if yield || m.contestedTooLongLocked(recordID) {
		m.endTurnLocked(recordID)
	} else {
		delete(m.records, recordID)
	}
	m.mu.Unlock()

	if err := m.releaseRecord(recordID); err != nil {
		logging.Debugf("lock: releasing cached record %d: %v", recordID, err)
	}
}

// ReleaseCached releases every hold no local key is using. Call it on unmount.
func (m *Manager) ReleaseCached() {
	m.mu.Lock()
	var cached []uint64
	for recordID, rec := range m.records {
		if rec.keys == 0 {
			cached = append(cached, recordID)
		}
	}
	m.mu.Unlock()

	// Records release in parallel: each is a device write, and an unmount may keep many.
	var wg sync.WaitGroup
	slots := make(chan struct{}, releaseParallelism)
	for _, recordID := range cached {
		m.mu.Lock()
		gen := uint64(0)
		if rec, ok := m.records[recordID]; ok {
			gen = rec.cacheGen
		}
		m.mu.Unlock()
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			m.expireCached(recordID, gen)
		})
	}
	wg.Wait()
}

// orderRank is a type's place in the lock order.
func orderRank(t LockType) int {
	if t == LockTypeFileIO {
		return -1
	}
	return int(t)
}

// checkLockOrder refuses a lock below one this goroutine holds: a lower type, or a lower record of the same type.
// holdsKeyLocked reports whether gid already holds key in a mode that covers mode. Taking it again only renews this
// node's slot of the record and waits for no other node, so the lock order does not apply.
func (m *Manager) holdsKeyLocked(key lockKey, mode LockMode, gid uint64) bool {
	held, ok := m.heldLocks[key]
	if !ok || held.goroutines[gid] == 0 {
		return false
	}
	rec := m.records[held.RecordID]
	return rec != nil && covers(rec.mode, mode)
}

func (m *Manager) checkLockOrder(key lockKey, recordID, gid uint64) error {
	for heldKey, held := range m.heldLocks {
		if heldKey == key || held.goroutines[gid] == 0 {
			continue
		}
		if orderRank(heldKey.Type) > orderRank(key.Type) {
			return fmt.Errorf("%w: cannot acquire %v while holding %v",
				ErrDeadlockRisk, key.Type, heldKey.Type)
		}
		if heldKey.Type == key.Type && held.RecordID > recordID {
			return fmt.Errorf("%w: cannot acquire type %v in record %d while holding its record %d; take locks of one type in record order",
				ErrDeadlockRisk, key.Type, recordID, held.RecordID)
		}
	}
	return nil
}

// Record returns the record a lock maps to; take several locks of one type in increasing record order.
func (m *Manager) Record(lockType LockType, resourceID uint64) uint64 {
	return m.hashToRecord(lockType, resourceID)
}

// hashToRecord maps a lock to a record position.
func (m *Manager) hashToRecord(lockType LockType, resourceID uint64) uint64 {
	// Simple hash combining type and resource ID
	hash := uint64(lockType) * 0x9E3779B97F4A7C15
	hash ^= resourceID * 0xC6A4A7935BD1E995
	hash ^= hash >> 33
	hash *= 0xFF51AFD7ED558CCD
	hash ^= hash >> 33

	records := m.size / RowSize
	if records < layoutRows || int(lockType) >= numLockTypes {
		return hash % records
	}
	return typeFirstRow[lockType] + hash%typeRows[lockType]
}

// SameRecord reports whether two locks map to one record, so one goroutine holding both holds the record in the stronger mode.
func (m *Manager) SameRecord(aType LockType, aID uint64, bType LockType, bID uint64) bool {
	return m.hashToRecord(aType, aID) == m.hashToRecord(bType, bID)
}

// HeldSince returns when this node claimed, from disk, the record that holds
// a key it holds. No other node held the record in a conflicting mode since
// then. It returns the zero time if this node does not hold the key.
func (m *Manager) HeldSince(lockType LockType, resourceID uint64) time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	held, ok := m.heldLocks[lockKey{Type: lockType, ResourceID: resourceID}]
	if !ok {
		return time.Time{}
	}
	return m.records[held.RecordID].since
}

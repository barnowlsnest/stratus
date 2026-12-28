package stream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"

	"github.com/barnowlsnest/stratus/internal/recovery"
	"github.com/barnowlsnest/stratus/internal/storage"
)

const stackField = "stack"

// DefaultMaxReadBytes is the encoded-size budget of one GetBatch. gRPC encodes
// each message into a pooled buffer of 256 B, 4 KB, 16 KB, 32 KB or 1 MB, and a
// lagging tail holds one. Staying under 32 KiB keeps that buffer at 32 KB: with
// 2048 lagging tails, 1024-record messages took 1 MB buffers each and peaked at
// 3.4 GiB RSS, against 427 MiB with messages under 32 KB, at the same CPU.
const DefaultMaxReadBytes = 32_000

// runState is where a Stream is in its life, guarded by Stream.mu. A Stream
// is single-use: it goes from new to running to ended, once.
type runState int

const (
	// stateNew is a Stream whose Start has not been called.
	stateNew runState = iota
	// stateRunning is a Stream whose Start has been called and has not
	// returned: loading the cache, then following the WAL.
	stateRunning
	// stateEnded is a Stream whose Start has returned. It cannot start again;
	// Start and WaitForStart return endErr.
	stateEnded
)

type (
	Info struct {
		FirstID       uint64
		LastID        uint64
		CachedRecords uint64
		FSRecords     uint64
		// MaxRangeRecords is the most records one Get returns.
		MaxRangeRecords uint64
	}

	Stream struct {
		subscriberBuffer int
		// cacheSize is how many of the newest records Start and ReconcileCache
		// load. Zero loads the whole WAL range.
		cacheSize int
		// maxReadBytes is the largest encoded size GetBatch returns.
		maxReadBytes int
		storage      *storage.Storage
		// cache holds the newest records. Reads change nothing in it and share
		// its lock, so tails do not wait for each other.
		cache *ring.Ring[storage.Record]
		// state, cancel and endErr are guarded by mu. cancel cancels Start's
		// context; endErr is why Start returned: ErrStopped, the failure
		// wrapped in ErrFeedStopped, or the cache-loading error.
		state  runState
		cancel context.CancelFunc
		endErr error
		// startedChan is closed when the cache is loaded and the feed begins;
		// doneChan when Start returns. Both are made in New, so a waiter that
		// comes before Start sees either.
		startedChan chan struct{}
		doneChan    chan struct{}
		// failed is set when the live feed ends with an error, before endFeed
		// takes mu, so a waiter that sees the stream stopped also sees whether
		// it failed.
		failed atomic.Bool
		// lastCached is the highest ID the cache-fill loop has put into the cache.
		// The loop receives IDs in order with no gaps, so every ID up to it has
		// been cached; reads stop here so they never miss on a fresh record.
		lastCached atomic.Uint64
		// firstID is the lowest ID reads can return. Cached so ReadOffset does
		// not take the WAL lock on every loop; updated on Start, Del, Reconcile,
		// and the first cacheBatch after an empty stream.
		firstID atomic.Uint64
		// watchers are the tails' wake channels; see Watch.
		watchers        watchers
		mu              sync.RWMutex
		newDataReadySig chan struct{}
		// beforeCache, when set, runs in the cache-fill loop on every batch
		// before it is cached. Only tests set it.
		beforeCache func([]*storage.Record)
		// beforeRaise, when set, runs between reading the WAL's first ID and
		// raising firstID to it. Only tests set it.
		beforeRaise func()
	}

	// Range is the inclusive range of IDs from first to last. The range of an
	// empty stream is 0-0: 0 is never a record's ID.
	Range struct {
		first uint64
		last  uint64
	}

	AddResult struct {
		StreamRange Range
		AddedRange  Range
		DedupCount  uint64
	}

	DelResult struct {
		StreamRange  Range
		DeletedRange Range
	}

	Option func(*Stream)
)

// TimePage is one page of the records written in a time range.
type TimePage struct {
	Records []*storage.TimedRecord
	// NextID is the first record of the next page, and EndID the last record of
	// the whole read. NextID is 0 on the last page.
	NextID uint64
	EndID  uint64
}

func (r Range) First() uint64 { return r.first }

func (r Range) Last() uint64 { return r.last }

// count is how many IDs the range holds.
func (r Range) count() uint64 {
	if r.first == 0 {
		return 0
	}

	return r.last - r.first + 1
}

func WithStorage(store *storage.Storage) Option {
	return func(s *Stream) {
		s.storage = store
	}
}

func WithCache(cache *ring.Ring[storage.Record]) Option {
	return func(s *Stream) {
		s.cache = cache
	}
}

// WithSubscriberBuffer sets how many new records may wait for the cache-fill
// loop, which is also the most it caches before it wakes the tails. Keep it at
// or below the cache's capacity: a larger batch would replace its own first
// records before a tail reads them, sending the tails to the WAL.
func WithSubscriberBuffer(buffer int) Option {
	return func(s *Stream) {
		s.subscriberBuffer = buffer
	}
}

// WithCacheSize sets how many of the newest records Start and ReconcileCache
// load into the cache. Pass the cache's capacity: older records would only be
// replaced again by the newer ones. Zero or less loads the whole WAL range.
func WithCacheSize(size int) Option {
	return func(s *Stream) {
		s.cacheSize = size
	}
}

// WithMaxReadBytes sets the largest encoded size of one GetBatch: each record's
// payload plus an upper bound on its protobuf overhead. Keep it under the
// clients' gRPC receive limit (4 MiB by default). Zero or less uses
// DefaultMaxReadBytes.
func WithMaxReadBytes(size int) Option {
	return func(s *Stream) {
		s.maxReadBytes = size
	}
}

func New(opts ...Option) (*Stream, error) {
	s := &Stream{
		startedChan:     make(chan struct{}),
		doneChan:        make(chan struct{}),
		newDataReadySig: make(chan struct{}),
	}
	for _, opt := range opts {
		opt(s)
	}

	if err := s.validate(); err != nil {
		return nil, err
	}

	if s.maxReadBytes <= 0 {
		s.maxReadBytes = DefaultMaxReadBytes
	}

	return s, nil
}

// DataReady returns a channel that is closed on the next change. Every caller
// shares it, so it suits a few waiters like Add; tails use Watch.
func (s *Stream) DataReady() <-chan struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.newDataReadySig
}

// Start loads the cache, then caches every new record until the feed ends or
// ctx is canceled. A Stream starts once: Start returns ErrAlreadyStarted while
// it runs, and once it has returned every later Start returns why it ended:
// ErrStopped, ErrFeedStopped, or the cache-loading error. A panic while it
// runs is logged with its stack and ends it with ErrFeedStopped wrapping
// recovery.ErrPanic.
func (s *Stream) Start(ctx context.Context) (err error) {
	runCtx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { s.end(err) }()
	// Runs before end: a panic fails the stream as a failed feed does.
	defer func() {
		if v := recover(); v != nil {
			stack, panicErr := recovery.Error(v)
			sharedlog.Error(fmt.Errorf("stream: cache-fill loop: %w", panicErr), logger.StringField(stackField, stack))
			s.failed.Store(true)
			err = fmt.Errorf("%w: %w", ErrFeedStopped, panicErr)
		}
	}()

	first, last := s.storage.Range()
	s.firstID.Store(first)
	if err := s.fetchAndCacheRecords(runCtx, first, last); err != nil {
		return err
	}
	s.lastCached.Store(last)

	sub, err := s.storage.Subscribe(runCtx, last, s.subscriberBuffer)
	if err != nil {
		return err
	}

	// The stream is started once this channel is closed (see IsStarted), so a
	// Stop right after WaitForStart always cancels it.
	s.mu.Lock()
	close(s.startedChan)
	s.mu.Unlock()

	return s.followFeed(sub)
}

// followFeed caches every record sub delivers and wakes the tails, until the
// feed ends. It returns nil after a normal stop, and ErrFeedStopped wrapping
// the cause when the feed failed.
func (s *Stream) followFeed(sub *storage.Subscription) error {
	limit := max(s.subscriberBuffer, 1)
	batch := make([]*storage.Record, 0, limit)
	records := sub.Records()
	for rec := range records {
		batch = receiveWaiting(records, append(batch, rec), limit)
		if s.beforeCache != nil {
			s.beforeCache(batch)
		}
		s.cacheBatch(batch)
		// Drop the references so the batch does not keep evicted records alive.
		clear(batch)
		batch = batch[:0]
		s.notify()
	}

	if feedErr := sub.Err(); feedErr != nil {
		// failed is set before end takes mu, so an Add that sees the stream
		// stopped also sees the failure.
		s.failed.Store(true)
		return fmt.Errorf("%w: %w", ErrFeedStopped, feedErr)
	}

	return nil
}

// begin moves a new Stream to running and returns the context Start runs
// with. It returns ErrAlreadyStarted while Start runs, and why Start ended
// once it has.
func (s *Stream) begin(ctx context.Context) (context.Context, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch s.state {
	case stateRunning:
		return nil, ErrAlreadyStarted
	case stateEnded:
		return nil, s.endErr
	case stateNew:
	}

	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.state = stateRunning

	return runCtx, nil
}

// end marks the Stream ended once Start returns err, records why, cancels
// Start's context, closes the done channel and wakes every waiter. A nil err,
// or a cache load cut short by a cancel, is recorded as ErrStopped.
func (s *Stream) end(err error) {
	s.mu.Lock()
	s.cancel()
	s.state = stateEnded
	s.endErr = err
	if err == nil || errors.Is(err, context.Canceled) {
		s.endErr = ErrStopped
	}
	close(s.doneChan)
	s.mu.Unlock()

	s.notify()
}

// Stop cancels a running Start, whether it is loading the cache or following
// the WAL, and waits for it to return or for ctx to end. It changes no state
// itself, so any number of Stops can run at once. On a Stream that is new or
// has ended it does nothing.
func (s *Stream) Stop(ctx context.Context) {
	s.mu.RLock()
	running := s.state == stateRunning
	cancel, done := s.cancel, s.doneChan
	s.mu.RUnlock()

	if !running {
		return
	}

	cancel()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

// WaitForStart waits up to timeout for Start to load the cache and begin its
// feed. It returns nil only while the stream is started, so a Stop right after
// it always cancels Start; once Start has returned, including after a failed
// cache load, it returns why.
func (s *Stream) WaitForStart(ctx context.Context, timeout time.Duration) error {
	tCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	select {
	case <-tCtx.Done():
		return tCtx.Err()
	case <-s.startedChan:
	case <-s.doneChan:
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.startedLocked() {
		return nil
	}

	return s.endErr
}

// isClosed reports whether ch is closed, without blocking.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// IsStarted reports whether Start has loaded the cache and is following the
// WAL.
func (s *Stream) IsStarted() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.startedLocked()
}

// startedLocked is IsStarted for a caller that holds mu.
func (s *Stream) startedLocked() bool {
	return s.state == stateRunning && isClosed(s.startedChan)
}

// Add writes records and waits until they are cached. It returns ErrFeedStopped
// without writing once the live feed has failed, and also when the feed fails
// before the records it wrote were cached: they are durable but not readable
// until a restart.
func (s *Stream) Add(ctx context.Context, records []*storage.Record) (AddResult, error) {
	if s.failed.Load() {
		return AddResult{}, ErrFeedStopped
	}

	res, err := s.storage.Write(ctx, records)
	if err != nil {
		return AddResult{}, err
	}

	if res.DuplicatesCount == uint64(len(records)) {
		return AddResult{}, ErrAllSkipped
	}

	addedLast := res.IDs[len(res.IDs)-1]
	s.waitCached(ctx, addedLast)
	if s.lastCached.Load() < addedLast && s.failed.Load() {
		return AddResult{}, ErrFeedStopped
	}

	result := AddResult{
		StreamRange: s.streamRange(),
		AddedRange: Range{
			first: res.IDs[0],
			last:  addedLast,
		},
		DedupCount: res.DuplicatesCount,
	}

	return result, nil
}

// cacheBatch puts a batch from the cache-fill loop into the cache, then moves
// lastCached up to its last record. Reads stop at lastCached, so every record a
// read can ask for is in place before it moves. The batch's IDs are
// consecutive: the WAL follower ends with an error rather than skip one.
func (s *Stream) cacheBatch(batch []*storage.Record) {
	s.cache.PutRange(batch[0].ID, batch)
	// Empty at Start leaves firstID at 0; the first cached record is the new
	// stream start.
	s.firstID.CompareAndSwap(0, batch[0].ID)
	s.lastCached.Store(batch[len(batch)-1].ID)
}

// receiveWaiting appends every record already waiting in records to batch
// without blocking, so one notify covers the whole batch. Every notify wakes
// every ReadOffset tail and each wake becomes one gRPC message per tail, so with
// many tails one notify per record made socket writes and the notify lock the
// bottleneck. It stops once batch holds limit records, so records arriving as
// fast as they are received cannot hold back the notify or grow batch forever.
func receiveWaiting(records <-chan *storage.Record, batch []*storage.Record, limit int) []*storage.Record {
	for len(batch) < limit {
		select {
		case r, ok := <-records:
			if !ok {
				return batch
			}
			batch = append(batch, r)
		default:
			return batch
		}
	}

	return batch
}

// waitCached blocks until the cache-fill loop has put id into the cache, ctx
// ends, or the stream stops. The records are already durable in every case, so
// giving up early on ctx or a normal stop is not an error: Add still reports
// what it wrote. Add checks for a failed feed itself.
func (s *Stream) waitCached(ctx context.Context, id uint64) {
	for {
		ready := s.DataReady()
		if s.lastCached.Load() >= id || !s.IsStarted() {
			return
		}

		select {
		case <-ready:
		case <-ctx.Done():
			return
		}
	}
}

// streamRange is the range reads can return: from the first ID up to the last
// ID in the cache.
func (s *Stream) streamRange() Range {
	return Range{first: s.firstID.Load(), last: s.lastCached.Load()}
}

// FirstID is the first ID reads can return. It is an atomic so ReadOffset can
// check it on every loop without taking the WAL lock: with many tails that
// lock contended with the commit path.
func (s *Stream) FirstID() uint64 {
	return s.firstID.Load()
}

// ReadableRange is the first and last ID reads can return, both 0 until the
// first record. Like FirstID it takes no lock. first may be past last for a
// while, when records are deleted before they are in the cache.
func (s *Stream) ReadableRange() (first, last uint64) {
	return s.firstID.Load(), s.lastCached.Load()
}

func (s *Stream) Info() Info {
	first, last := s.storage.Range()
	stored := Range{first: first, last: last}
	visible := s.streamRange()
	cacheEntriesCount := max(s.cache.Len(), 0)

	return Info{
		FirstID:         visible.first,
		LastID:          visible.last,
		FSRecords:       stored.count(),
		CachedRecords:   uint64(cacheEntriesCount),
		MaxRangeRecords: s.storage.MaxRangeRecords(),
	}
}

// Get appends the records fromID through toID to dst and returns the extended
// slice. Both IDs must be non-zero, and the range clamped to the cached window
// must hold at most the storage's max range records (storage.ClampReadRange),
// so a read never holds more than that many records, wherever they are read
// from. A caller reading repeatedly can pass the previous result back as
// dst[:0] so each read does not allocate a new slice: with 512 tails those
// slices were 68% of the bytes the stream allocated. On an error it returns dst
// with its original length, so the caller keeps the slice: a tail waiting for
// new records gets ErrOutOfBounds on every check.
func (s *Stream) Get(ctx context.Context, fromID, toID uint64, dst []*storage.Record) ([]*storage.Record, error) {
	first, last, err := s.storage.ClampReadRange(fromID, toID, s.firstID.Load(), s.lastCached.Load())
	if err != nil {
		return dst, err
	}

	return s.getRange(ctx, Range{first: first, last: last}, dst, &readBudget{})
}

// GetBatch is Get for a read sent as one message, such as a tail's. It reads at
// most the storage's max read batch size records, and stops before the record
// that would take their encoded size past maxReadBytes; the first record is always
// returned, however large, so a reader never stalls on it. A reader far behind
// thus gets its backlog in bounded batches: in one message it held the whole
// backlog in server memory and failed past the client's receive limit.
func (s *Stream) GetBatch(ctx context.Context, fromID, toID uint64, dst []*storage.Record) ([]*storage.Record, error) {
	// firstID and lastCached avoid WAL locks on every ReadOffset loop; with many
	// tails ClampBatch's FirstLSN/LastLSN contended with the commit path.
	first, last, err := s.storage.ClampBatch(fromID, toID, s.firstID.Load(), s.lastCached.Load())
	if err != nil {
		return dst, err
	}

	return s.getRange(ctx, Range{first: first, last: last}, dst, &readBudget{limit: s.maxReadBytes})
}

// MaxBatchRecords is the most records one GetBatch returns.
func (s *Stream) MaxBatchRecords() uint64 {
	return s.storage.MaxBatchRecords()
}

// FindByTime returns the first page of the records written from start to end,
// both included, up to the last readable record; a zero end has no upper limit.
// The page is empty when there are none. It reads from the WAL, because cached
// records do not hold their write time.
func (s *Stream) FindByTime(ctx context.Context, start, end time.Time) (TimePage, error) {
	from, to, err := s.storage.FindTimeRange(ctx, s.firstID.Load(), s.lastCached.Load(), start, end)
	if err != nil || from == 0 {
		return TimePage{}, err
	}

	return s.timePage(ctx, Range{first: from, last: to}, false)
}

// NextByTime returns the page that starts at nextID of a read that ends at
// endID, both from an earlier page. It returns storage.ErrOutOfBounds when
// nextID was deleted since, or when endID is not in the stream.
func (s *Stream) NextByTime(ctx context.Context, nextID, endID uint64) (TimePage, error) {
	if endID > s.lastCached.Load() {
		return TimePage{}, storage.ErrOutOfBounds
	}

	return s.timePage(ctx, Range{first: nextID, last: endID}, true)
}

// timePage reads the records of ids until the page holds the storage's max
// range records or maxReadBytes; it always takes at least one record.
func (s *Stream) timePage(ctx context.Context, ids Range, resumed bool) (TimePage, error) {
	page := TimePage{EndID: ids.last}
	budget := readBudget{limit: s.maxReadBytes}
	limit := s.storage.MaxRangeRecords()

	err := s.storage.ReadTimed(ctx, ids.first, ids.last, resumed, func(r *storage.TimedRecord) bool {
		if uint64(len(page.Records)) >= limit || !budget.take(len(r.Bytes)+writtenAtOverhead) {
			page.NextID = r.ID

			return false
		}
		page.Records = append(page.Records, r)

		return true
	})
	if err != nil {
		return TimePage{}, err
	}

	return page, nil
}

// getRange appends the records of ids, an already clamped range, to dst until
// budget stops taking them.
func (s *Stream) getRange(
	ctx context.Context,
	ids Range,
	dst []*storage.Record,
	budget *readBudget,
) ([]*storage.Record, error) {
	// The next ID to read is always base plus the length of records. Should
	// base wrap below zero, adding the length wraps it back.
	start := len(dst)
	base := ids.first - uint64(start)
	records := growRecords(dst, ids.count())

	// One range lookup takes the cache lock once per read. A lookup per ID took
	// it once per record, and with many tails waking on the same batch the lock
	// was the main CPU cost.
	cached, missErr := s.cache.GetRange(ids.first, ids.last, records)
	cached, fits := budget.fit(cached, start)
	if missErr == nil || !fits {
		return cached, nil
	}

	// Read the rest of the range from the first miss with one WAL reader, which
	// costs one open and one index lookup instead of one per record.
	missed := Range{first: base + uint64(len(cached)), last: ids.last}
	read, err := s.readRange(ctx, missed, cached, budget)
	if err != nil {
		return records[:start], err
	}

	return read, nil
}

// growRecords returns dst with room for n more records, so a reused dst with
// enough room is not reallocated and a new one is allocated once at its final
// size.
func growRecords(dst []*storage.Record, n uint64) []*storage.Record {
	if uint64(cap(dst)) >= uint64(len(dst))+n {
		return dst
	}

	grown := make([]*storage.Record, len(dst), uint64(len(dst))+n)
	copy(grown, dst)

	return grown
}

func (s *Stream) Del(ctx context.Context, upTo uint64) (DelResult, error) {
	oldFirst, oldLast := s.storage.Range()
	if err := s.storage.Del(ctx, upTo); err != nil {
		// Some records may be gone already: the WAL removes whole files first,
		// then trims one, and ctx may end in between.
		if newFirst, _ := s.storage.Range(); newFirst > oldFirst {
			s.raiseFirstID(newFirst)
			s.cache.DeleteRange(oldFirst, newFirst-1)
			s.notify()
		}

		return DelResult{}, err
	}

	newFirst, _ := s.storage.Range()
	s.raiseFirstID(newFirst)
	evictBelow := newFirst
	if newFirst == 0 {
		evictBelow = oldLast + 1
	}

	result := DelResult{
		StreamRange: s.streamRange(),
	}
	if evictBelow <= oldFirst {
		return result, nil
	}

	result.DeletedRange = Range{first: oldFirst, last: evictBelow - 1}

	// DeleteRange costs at most one pass over the cache, where listing every
	// deleted ID cost memory and lock time that grew with the deleted range.
	s.cache.DeleteRange(oldFirst, evictBelow-1)
	s.notify()

	return result, nil
}

// ReconcileCache rebuilds the in-memory cache so it mirrors what is currently
// on disk. It empties the cache before repopulating it from the persisted
// range, guaranteeing that no entries deleted from disk survive as stale cache
// entries afterward.
func (s *Stream) ReconcileCache(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.cache.Clear()
	first, last := s.storage.Range()
	s.raiseFirstID(first)

	return s.fetchAndCacheRecords(ctx, first, last)
}

// raiseFirstID moves firstID up to first, the WAL's first ID read just before.
// It never moves it down: a Del running at the same time may have moved it
// further, and reads would then ask for records that are gone.
func (s *Stream) raiseFirstID(first uint64) {
	if s.beforeRaise != nil {
		s.beforeRaise()
	}

	for current := s.firstID.Load(); current < first; current = s.firstID.Load() {
		if s.firstID.CompareAndSwap(current, first) {
			return
		}
	}
}

// readRange reads the records of ids from the WAL in one pass and appends each
// to records. The records are not cached: the cache holds the newest records,
// which every live tail reads, and has no room for older ones.
// It stops once budget refuses a record, so a reader far behind does not read
// its whole backlog into memory.
func (s *Stream) readRange(
	ctx context.Context,
	ids Range,
	records []*storage.Record,
	budget *readBudget,
) ([]*storage.Record, error) {
	err := s.storage.ReadEach(ctx, ids.first, ids.last, func(r *storage.Record) error {
		if !budget.take(len(r.Bytes)) {
			return errBudgetSpent
		}
		records = append(records, r)

		return nil
	})
	if err != nil && !errors.Is(err, errBudgetSpent) {
		return nil, err
	}

	return records, nil
}

// fetchAndCacheRecords loads the newest cacheSize records of [fromID, toID]
// into the cache. Loading more would only have the newer records replace them.
// Records that arrive meanwhile are safe: the cache never replaces a newer
// record with an older one. On an empty stream, 0-0, it loads nothing.
func (s *Stream) fetchAndCacheRecords(ctx context.Context, fromID, toID uint64) error {
	if fromID == 0 {
		return nil
	}

	if s.cacheSize > 0 && toID-fromID+1 > uint64(s.cacheSize) {
		fromID = toID - uint64(s.cacheSize) + 1
	}

	return s.storage.ReadEach(ctx, fromID, toID, func(r *storage.Record) error {
		s.cache.Put(r.ID, r)

		return nil
	})
}

func (s *Stream) validate() error {
	switch {
	case s.storage == nil:
		return ErrNilStorage
	case s.cache == nil:
		return ErrNilCache
	default:
		return nil
	}
}

func (s *Stream) notify() {
	s.mu.Lock()
	prev := s.newDataReadySig
	s.newDataReadySig = make(chan struct{})
	s.mu.Unlock()
	close(prev)

	s.watchers.wake()
}

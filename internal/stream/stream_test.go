package stream_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

const startTimeout = 5 * time.Second

type StreamSuite struct {
	suite.Suite
	nextKey uint64
}

func TestStreamSuite(t *testing.T) {
	suite.Run(t, new(StreamSuite))
}

// started is a running stream over a fresh WAL, with direct handles on its
// WAL, storage and cache so tests can check what reached each, and the error
// Start returned once it does.
type started struct {
	stream   *stream.Stream
	wal      *wal.WAL
	storage  *storage.Storage
	cache    *ring.Ring[storage.Record]
	startErr <-chan error
}

// newRecords builds count records with dedup keys unique within the suite.
func (s *StreamSuite) newRecords(count int) []*storage.Record {
	records := make([]*storage.Record, 0, count)
	for range count {
		s.nextKey++
		records = append(records, &storage.Record{DedupKey: s.nextKey, Bytes: fmt.Appendf(nil, "rec-%d", s.nextKey)})
	}

	return records
}

// start writes preload records straight to storage, then starts a stream over
// it and waits until the cache is warm. The stream is stopped on cleanup.
func (s *StreamSuite) start(preload int) *started {
	s.T().Helper()

	return s.startSized(preload, 1024, 0)
}

// startSized is start with a cache of capacity and a stream that preloads the
// newest cacheSize records (zero preloads all of them).
func (s *StreamSuite) startSized(preload, capacity, cacheSize int) *started {
	s.T().Helper()

	return s.startWith(startConfig{preload: s.newRecords(preload), capacity: capacity, cacheSize: cacheSize, buffer: 1})
}

// startConfig is what startWith builds a stream from; zero read limits keep the
// storage's and the stream's defaults.
type startConfig struct {
	preload      []*storage.Record
	capacity     int
	cacheSize    int
	buffer       int
	maxReadBytes int
	maxReadBatch uint64
	maxRange     uint64
}

// startWith writes cfg.preload straight to storage, then starts a stream over
// it as cfg describes and waits until the cache is warm.
func (s *StreamSuite) startWith(cfg startConfig) *started {
	s.T().Helper()

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)

	st, err := storage.New(context.Background(),
		storage.WithWAL(w),
		storage.WithDir(dir),
		storage.WithDeduplicator(dedup.New(0)),
		storage.WithMaxReadBatchSize(cfg.maxReadBatch),
		storage.WithMaxRangeRecords(cfg.maxRange),
	)
	s.Require().NoError(err)

	if len(cfg.preload) > 0 {
		_, err = st.Write(context.Background(), cfg.preload)
		s.Require().NoError(err)
	}

	cache := ring.New[storage.Record](cfg.capacity)
	str, err := stream.New(
		stream.WithStorage(st),
		stream.WithCache(cache),
		stream.WithCacheSize(cfg.cacheSize),
		stream.WithSubscriberBuffer(cfg.buffer),
		stream.WithMaxReadBytes(cfg.maxReadBytes),
	)
	s.Require().NoError(err)

	startErr := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() { startErr <- str.Start(context.Background()) })
	s.Require().NoError(str.WaitForStart(context.Background(), startTimeout))

	s.T().Cleanup(func() {
		str.Stop(context.Background())
		wg.Wait()
		_ = w.Close()
	})

	return &started{stream: str, wal: w, storage: st, cache: cache, startErr: startErr}
}

// Add returns only once every record it wrote is already in the cache, and the
// stream range it reports ends at the last cached ID.
func (s *StreamSuite) TestAddReturnsOnceCached() {
	tests := []struct {
		name    string
		preload int
		batch   int
	}{
		{name: "empty stream, one record", preload: 0, batch: 1},
		{name: "empty stream, batch", preload: 0, batch: 5},
		{name: "warm stream, batch", preload: 3, batch: 5},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.start(tc.preload)

			actual, err := str.stream.Add(context.Background(), s.newRecords(tc.batch))
			s.Require().NoError(err)

			expectedLast := uint64(tc.preload + tc.batch)
			s.Equal(expectedLast, actual.AddedRange.Last())
			s.Equal(expectedLast, actual.StreamRange.Last())
			s.Equal(expectedLast, str.stream.Info().LastID)

			for id := actual.AddedRange.First(); id <= actual.AddedRange.Last(); id++ {
				_, cacheErr := str.cache.Get(id)
				s.NoError(cacheErr, "record %d must be cached when Add returns", id)
			}
		})
	}
}

// Reads stop at the last cached ID even when the WAL already holds more records.
func (s *StreamSuite) TestGetStopsAtLastCached() {
	str := s.start(5)

	// With the stream stopped, records written straight to storage reach the WAL
	// but never the cache.
	str.stream.Stop(context.Background())
	_, err := str.storage.Write(context.Background(), s.newRecords(3))
	s.Require().NoError(err)

	tests := []struct {
		expectedErr error
		name        string
		fromID      uint64
		toID        uint64
		expectedIDs []uint64
	}{
		{name: "range past the cache is clamped", fromID: 1, toID: 8, expectedIDs: []uint64{1, 2, 3, 4, 5}},
		{name: "end past the cache stops at the cache", fromID: 4, toID: 100, expectedIDs: []uint64{4, 5}},
		{name: "range beyond the cache is out of bounds", fromID: 6, toID: 8, expectedErr: storage.ErrOutOfBounds},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			records, getErr := str.stream.Get(context.Background(), tc.fromID, tc.toID, nil)
			if tc.expectedErr != nil {
				s.Require().ErrorIs(getErr, tc.expectedErr)

				return
			}

			s.Require().NoError(getErr)
			actual := make([]uint64, 0, len(records))
			for _, r := range records {
				actual = append(actual, r.ID)
			}
			s.Equal(tc.expectedIDs, actual)
		})
	}

	info := str.stream.Info()
	s.Equal(uint64(5), info.LastID)
	s.Equal(uint64(8), info.FSRecords)
}

// When the stream has stopped, Add still writes and returns its normal result
// without waiting for a cache that will never be filled.
func (s *StreamSuite) TestAddAfterStopReturnsResult() {
	str := s.start(2)
	str.stream.Stop(context.Background())

	actual, err := str.stream.Add(context.Background(), s.newRecords(3))
	s.Require().NoError(err)
	s.Equal(uint64(3), actual.AddedRange.First())
	s.Equal(uint64(5), actual.AddedRange.Last())
	s.Equal(uint64(2), actual.StreamRange.Last())
}

// cachedIDs lists which of the IDs 1..upTo are in the cache.
func cachedIDs(cache *ring.Ring[storage.Record], upTo uint64) []uint64 {
	var ids []uint64
	for id := uint64(1); id <= upTo; id++ {
		if _, err := cache.Get(id); err == nil {
			ids = append(ids, id)
		}
	}

	return ids
}

// Start loads only the newest cacheSize records, the ones a cache of that size
// would keep anyway.
func (s *StreamSuite) TestStartLoadsNewestRecords() {
	tests := []struct {
		name        string
		preload     int
		cacheSize   int
		expectedIDs []uint64
	}{
		{name: "more records than the cache", preload: 10, cacheSize: 4, expectedIDs: []uint64{7, 8, 9, 10}},
		{name: "fewer records than the cache", preload: 3, cacheSize: 4, expectedIDs: []uint64{1, 2, 3}},
		{name: "zero size loads everything", preload: 5, cacheSize: 0, expectedIDs: []uint64{1, 2, 3, 4, 5}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.startSized(tc.preload, 1024, tc.cacheSize)

			actual := cachedIDs(str.cache, uint64(tc.preload))
			s.Equal(tc.expectedIDs, actual)
		})
	}
}

// Records no longer in the cache are read from the WAL, in order and with the
// payloads that were written, and are not cached again. Records that were
// already cached stay cached.
func (s *StreamSuite) TestGetReadsEvictedRecords() {
	tests := []struct {
		name        string
		fromID      uint64
		toID        uint64
		expectedIDs []uint64
	}{
		{name: "all evicted", fromID: 1, toID: 3, expectedIDs: []uint64{1, 2, 3}},
		{name: "evicted then cached", fromID: 5, toID: 8, expectedIDs: []uint64{5, 6, 7, 8}},
		{name: "all cached", fromID: 8, toID: 10, expectedIDs: []uint64{8, 9, 10}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			// Preloading 4 of 10 records caches only IDs 7..10. The cache has
			// room for the others, so caching what Get read would show.
			str := s.startSized(10, 1024, 4)

			records, err := str.stream.Get(context.Background(), tc.fromID, tc.toID, nil)
			s.Require().NoError(err)

			actual := make([]uint64, 0, len(records))
			for _, r := range records {
				actual = append(actual, r.ID)

				expected, readErr := str.storage.Read(context.Background(), r.ID, r.ID)
				s.Require().NoError(readErr)
				s.Equal(expected[0].Bytes, r.Bytes)
			}
			s.Equal(tc.expectedIDs, actual)

			// Only the preloaded IDs 7..10 are cached, whatever Get read.
			s.Equal([]uint64{7, 8, 9, 10}, cachedIDs(str.cache, 10))
		})
	}
}

// Get returns the right records, in order and after what dst already holds,
// whether they come from the cache or from the WAL. After 20 records a cache of
// 8 holds IDs 13..20.
func (s *StreamSuite) TestGetAppendsToDst() {
	str := s.startSized(0, 8, 0)
	for range 4 {
		_, err := str.stream.Add(context.Background(), s.newRecords(5))
		s.Require().NoError(err)
	}

	prefix := &storage.Record{ID: 999}

	tests := []struct {
		name        string
		fromID      uint64
		toID        uint64
		expectedIDs []uint64
	}{
		{name: "only cached records", fromID: 15, toID: 20, expectedIDs: []uint64{999, 15, 16, 17, 18, 19, 20}},
		{name: "evicted and cached records", fromID: 10, toID: 14, expectedIDs: []uint64{999, 10, 11, 12, 13, 14}},
		{name: "only evicted records", fromID: 1, toID: 4, expectedIDs: []uint64{999, 1, 2, 3, 4}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			records, err := str.stream.Get(context.Background(), tc.fromID, tc.toID, []*storage.Record{prefix})
			s.Require().NoError(err)
			s.Require().Same(prefix, records[0])

			actual := make([]uint64, 0, len(records))
			for _, r := range records {
				actual = append(actual, r.ID)
				if r == prefix {
					continue
				}

				expected, readErr := str.storage.Read(context.Background(), r.ID, r.ID)
				s.Require().NoError(readErr)
				s.Equal(expected[0].Bytes, r.Bytes)
			}
			s.Equal(tc.expectedIDs, actual)
		})
	}

	// A read past the newest record fails and hands dst back, so a tail waiting
	// for new records keeps its slice.
	dst := []*storage.Record{prefix}
	actual, err := str.stream.Get(context.Background(), 21, 25, dst)
	s.Require().ErrorIs(err, storage.ErrOutOfBounds)
	s.Equal(dst, actual)
}

// A watcher is woken by each change after Watch, keeps at most one pending
// wake-up so the stream never blocks on it, and is not woken after stop.
func (s *StreamSuite) TestWatch() {
	str := s.start(0)
	wake, stop := str.stream.Watch()

	received := func() bool {
		select {
		case <-wake:
			return true
		case <-time.After(50 * time.Millisecond):
			return false
		}
	}

	tests := []struct {
		name     string
		adds     int
		stop     bool
		expected []bool
	}{
		{name: "one add wakes once", adds: 1, expected: []bool{true, false}},
		{name: "unread adds leave one wake-up", adds: 3, expected: []bool{true, false}},
		{name: "no wake-up after stop", adds: 1, stop: true, expected: []bool{false}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			if tc.stop {
				stop()
				stop()
			}

			for range tc.adds {
				_, err := str.stream.Add(context.Background(), s.newRecords(1))
				s.Require().NoError(err)
			}

			actual := make([]bool, 0, len(tc.expected))
			for range tc.expected {
				actual = append(actual, received())
			}
			s.Equal(tc.expected, actual)
		})
	}
}

// Del removes the deleted IDs from the cache and keeps the record at upTo, both
// when the deleted range is narrower than the cache and when it is wider and
// only partly cached.
func (s *StreamSuite) TestDelEvictsDeletedRecords() {
	tests := []struct {
		name              string
		expectedCachedIDs []uint64
		preload           int
		capacity          int
		cacheSize         int
		upTo              uint64
		expectedDeleted   [2]uint64
		expectedStream    [2]uint64
	}{
		{
			// All 10 records are cached and 3 are deleted.
			name: "range narrower than the cache", preload: 10, capacity: 1024, cacheSize: 0, upTo: 4,
			expectedDeleted: [2]uint64{1, 3}, expectedStream: [2]uint64{4, 10},
			expectedCachedIDs: []uint64{4, 5, 6, 7, 8, 9, 10},
		},
		{
			// Only IDs 7..10 are cached and 8 are deleted, so 7 and 8 must go.
			name: "range wider than the cache", preload: 10, capacity: 4, cacheSize: 4, upTo: 9,
			expectedDeleted: [2]uint64{1, 8}, expectedStream: [2]uint64{9, 10},
			expectedCachedIDs: []uint64{9, 10},
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.startSized(tc.preload, tc.capacity, tc.cacheSize)

			actual, err := str.stream.Del(context.Background(), tc.upTo)
			s.Require().NoError(err)

			s.Equal(tc.expectedDeleted, [2]uint64{actual.DeletedRange.First(), actual.DeletedRange.Last()})
			s.Equal(tc.expectedStream, [2]uint64{actual.StreamRange.First(), actual.StreamRange.Last()})
			s.Equal(tc.expectedCachedIDs, cachedIDs(str.cache, uint64(tc.preload)))
			s.Equal(tc.expectedStream[0], str.stream.FirstID())
		})
	}
}

// TestFirstIDFromEmptyStart covers the empty-WAL path: firstID stays 0 until
// the first cacheBatch, then tracks deletes without consulting the WAL.
func (s *StreamSuite) TestFirstIDFromEmptyStart() {
	str := s.start(0)
	s.Equal(uint64(0), str.stream.FirstID())

	_, err := str.stream.Add(context.Background(), s.newRecords(3))
	s.Require().NoError(err)
	s.Equal(uint64(1), str.stream.FirstID())

	_, err = str.stream.Del(context.Background(), 3)
	s.Require().NoError(err)
	s.Equal(uint64(3), str.stream.FirstID())
}

// The readable range ends at the last record in the cache, not in the WAL: one
// written after the stream stopped is never read.
func (s *StreamSuite) TestReadableRange() {
	ctx := context.Background()
	str := s.start(0)
	expect := func(expected [2]uint64) {
		first, last := str.stream.ReadableRange()
		s.Equal(expected, [2]uint64{first, last})
	}
	expect([2]uint64{0, 0})

	_, err := str.stream.Add(ctx, s.newRecords(3))
	s.Require().NoError(err)
	expect([2]uint64{1, 3})

	_, err = str.stream.Del(ctx, 2)
	s.Require().NoError(err)
	expect([2]uint64{2, 3})

	str.stream.Stop(ctx)
	_, err = str.stream.Add(ctx, s.newRecords(1))
	s.Require().NoError(err)
	_, inWAL := str.storage.Range()
	s.Equal(uint64(4), inWAL)
	expect([2]uint64{2, 3})
}

// MaxBatchRecords is the limit GetBatch keeps to.
func (s *StreamSuite) TestMaxBatchRecords() {
	str := s.startWith(startConfig{preload: s.newRecords(5), capacity: 16, buffer: 1, maxReadBatch: 3})
	s.Equal(uint64(3), str.stream.MaxBatchRecords())

	records, err := str.stream.GetBatch(context.Background(), 1, 5, nil)
	s.Require().NoError(err)
	s.Len(records, 3)
}

// An empty stream has the range 0-0, which holds no records: Info counts none
// and ReconcileCache has nothing to load.
func (s *StreamSuite) TestInfoAndReconcileBySize() {
	tests := []struct {
		name     string
		preload  int
		expected stream.Info
	}{
		{name: "empty", preload: 0, expected: stream.Info{}},
		{name: "one record", preload: 1, expected: stream.Info{FirstID: 1, LastID: 1, CachedRecords: 1, FSRecords: 1}},
		{name: "several records", preload: 3, expected: stream.Info{FirstID: 1, LastID: 3, CachedRecords: 3, FSRecords: 3}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.start(tc.preload).stream
			tc.expected.MaxRangeRecords = str.Info().MaxRangeRecords

			s.Equal(tc.expected, str.Info())
			s.Require().NoError(str.ReconcileCache(context.Background()))
			s.Equal(tc.expected, str.Info())
		})
	}
}

// newSizedRecords builds count records of size bytes each, with dedup keys
// unique within the suite.
func (s *StreamSuite) newSizedRecords(count, size int) []*storage.Record {
	records := make([]*storage.Record, 0, count)
	for range count {
		s.nextKey++
		records = append(records, &storage.Record{DedupKey: s.nextKey, Bytes: make([]byte, size)})
	}

	return records
}

func recordIDs(records []*storage.Record) []uint64 {
	ids := make([]uint64, 0, len(records))
	for _, r := range records {
		ids = append(ids, r.ID)
	}

	return ids
}

// GetBatch stops at the max read batch size and before the record that would
// take the encoded size past maxReadBytes, whether the records come from the
// cache or from the WAL, and always returns the first record even when it alone
// is over the budget. All records have 10-byte payloads, which the budget
// counts as 30 bytes with overhead.
func (s *StreamSuite) TestGetBatchLimits() {
	const (
		cached = iota
		evicted
	)

	tests := []struct {
		name         string
		source       int
		fromID       uint64
		maxReadBatch uint64
		maxReadBytes int
		expectedIDs  []uint64
	}{
		{name: "cached, cut by bytes", source: cached, fromID: 1, maxReadBatch: 1024, maxReadBytes: 95, expectedIDs: []uint64{1, 2, 3}},
		{name: "cached, budget exactly met", source: cached, fromID: 5, maxReadBatch: 1024, maxReadBytes: 90, expectedIDs: []uint64{5, 6, 7}},
		{name: "cached, record over budget", source: cached, fromID: 1, maxReadBatch: 1024, maxReadBytes: 5, expectedIDs: []uint64{1}},
		{name: "cached, cut by count", source: cached, fromID: 1, maxReadBatch: 4, maxReadBytes: 1 << 20, expectedIDs: []uint64{1, 2, 3, 4}},
		{name: "evicted, cut by bytes", source: evicted, fromID: 1, maxReadBatch: 1024, maxReadBytes: 95, expectedIDs: []uint64{1, 2, 3}},
		{name: "evicted, record over budget", source: evicted, fromID: 1, maxReadBatch: 1024, maxReadBytes: 5, expectedIDs: []uint64{1}},
		{name: "evicted, cut by count", source: evicted, fromID: 1, maxReadBatch: 4, maxReadBytes: 1 << 20, expectedIDs: []uint64{1, 2, 3, 4}},
		{
			name: "evicted, whole range fits", source: evicted, fromID: 3, maxReadBatch: 1024, maxReadBytes: 1 << 20,
			expectedIDs: []uint64{3, 4, 5, 6, 7, 8, 9, 10},
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			// cached preloads all 10 records; evicted only IDs 7..10, so reads from
			// ID 1 go to the WAL.
			cfg := startConfig{
				preload:      s.newSizedRecords(10, 10),
				capacity:     1024,
				buffer:       1,
				maxReadBatch: tc.maxReadBatch,
				maxReadBytes: tc.maxReadBytes,
			}
			if tc.source == evicted {
				cfg.cacheSize = 4
			}
			str := s.startWith(cfg)

			actual, err := str.stream.GetBatch(context.Background(), tc.fromID, ^uint64(0), nil)
			s.Require().NoError(err)
			s.Equal(tc.expectedIDs, recordIDs(actual))
		})
	}
}

// Get, used by ReadRange, is held to neither GetBatch limit.
func (s *StreamSuite) TestGetIgnoresBatchLimits() {
	str := s.startWith(startConfig{
		preload:      s.newSizedRecords(10, 10),
		capacity:     1024,
		buffer:       1,
		cacheSize:    4,
		maxReadBatch: 2,
		maxReadBytes: 5,
	})

	actual, err := str.stream.Get(context.Background(), 1, 10, nil)
	s.Require().NoError(err)
	s.Equal([]uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, recordIDs(actual))
}

// Get refuses a range with a zero ID, or one that holds more than the max range
// records once clamped to the cached window, and hands dst back untouched, so
// a refused read never reads records into memory. Ranges within the limit are
// read wherever the records are: IDs 1..6 are not in the cache.
func (s *StreamSuite) TestGetRangeLimit() {
	str := s.startWith(startConfig{
		preload:   s.newRecords(10),
		capacity:  1024,
		buffer:    1,
		cacheSize: 4,
		maxRange:  3,
	})

	prefix := &storage.Record{ID: 999}

	tests := []struct {
		expectedErr error
		name        string
		fromID      uint64
		toID        uint64
		expectedIDs []uint64
	}{
		{name: "evicted range of exactly the limit", fromID: 1, toID: 3, expectedIDs: []uint64{999, 1, 2, 3}},
		{name: "cached range of exactly the limit", fromID: 8, toID: 10, expectedIDs: []uint64{999, 8, 9, 10}},
		{name: "within limit once clamped", fromID: 9, toID: 50, expectedIDs: []uint64{999, 9, 10}},
		{name: "one past the limit", fromID: 1, toID: 4, expectedErr: storage.ErrTooLongRangeToRead},
		{name: "whole stream", fromID: 1, toID: ^uint64(0), expectedErr: storage.ErrTooLongRangeToRead},
		{name: "zero start", fromID: 0, toID: 2, expectedErr: storage.ErrZeroRangeBound},
		{name: "zero end", fromID: 9, toID: 0, expectedErr: storage.ErrZeroRangeBound},
		{name: "zero start and end", fromID: 0, toID: 0, expectedErr: storage.ErrZeroRangeBound},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dst := []*storage.Record{prefix}
			actual, err := str.stream.Get(context.Background(), tc.fromID, tc.toID, dst)
			if tc.expectedErr != nil {
				s.Require().ErrorIs(err, tc.expectedErr)
				s.Equal(dst, actual)
				s.Equal(1, cap(actual))

				return
			}

			s.Require().NoError(err)
			s.Equal(tc.expectedIDs, recordIDs(actual))
		})
	}
}

// pageIDs reads every page from start on and returns the IDs of each.
func (s *StreamSuite) pageIDs(str *stream.Stream, start time.Time) [][]uint64 {
	s.T().Helper()

	var pages [][]uint64
	page, err := str.FindByTime(context.Background(), start, time.Time{})
	for {
		s.Require().NoError(err)
		ids := make([]uint64, 0, len(page.Records))
		for _, r := range page.Records {
			ids = append(ids, r.ID)
		}
		pages = append(pages, ids)
		if page.NextID == 0 {
			return pages
		}
		page, err = str.NextByTime(context.Background(), page.NextID, page.EndID)
	}
}

// Pages end at the record limit or the byte limit, whichever comes first, hold
// at least one record, and together hold every record once, although all of
// them share one write time.
func (s *StreamSuite) TestTimePages() {
	tests := []struct {
		name         string
		payload      int
		maxRange     uint64
		maxReadBytes int
		expected     [][]uint64
	}{
		{name: "one page", payload: 10, expected: [][]uint64{{1, 2, 3, 4, 5}}},
		{name: "exactly full page", payload: 10, maxRange: 5, expected: [][]uint64{{1, 2, 3, 4, 5}}},
		{name: "record limit", payload: 10, maxRange: 2, expected: [][]uint64{{1, 2}, {3, 4}, {5}}},
		// Each record counts as 100 bytes: 66 of payload, 20 of overhead and 14
		// of write time, without which three would fit.
		{name: "byte limit", payload: 66, maxReadBytes: 260, expected: [][]uint64{{1, 2}, {3, 4}, {5}}},
		{name: "records over the byte limit", payload: 300, maxReadBytes: 200, expected: [][]uint64{{1}, {2}, {3}, {4}, {5}}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			records := s.newRecords(5)
			for _, r := range records {
				r.Bytes = make([]byte, tc.payload)
			}
			str := s.startWith(startConfig{
				preload: records, capacity: 16, buffer: 1, maxRange: tc.maxRange, maxReadBytes: tc.maxReadBytes,
			})

			s.Equal(tc.expected, s.pageIDs(str.stream, time.Unix(0, 0)))
		})
	}
}

// Like every read, a search by time stops at the last cached record, and a
// later page cannot go past it.
func (s *StreamSuite) TestTimePagesStopAtLastCached() {
	str := s.start(3)
	str.stream.Stop(context.Background())
	_, err := str.storage.Write(context.Background(), s.newRecords(2))
	s.Require().NoError(err)

	s.Equal([][]uint64{{1, 2, 3}}, s.pageIDs(str.stream, time.Unix(0, 0)))

	_, err = str.stream.NextByTime(context.Background(), 1, 4)
	s.ErrorIs(err, storage.ErrOutOfBounds)
}

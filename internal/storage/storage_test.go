package storage_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
)

type StorageSuite struct {
	suite.Suite
}

func TestStorageSuite(t *testing.T) {
	suite.Run(t, new(StorageSuite))
}

// newStorage opens a fresh WAL-backed storage with opts and appends count records.
func (s *StorageSuite) newStorage(count int, opts ...storage.Option) *storage.Storage {
	s.T().Helper()

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := storage.New(context.Background(), append([]storage.Option{
		storage.WithWAL(w),
		storage.WithDir(dir),
		storage.WithDeduplicator(dedup.New(0)),
	}, opts...)...)
	s.Require().NoError(err)

	if count == 0 {
		return st
	}

	records := make([]*storage.Record, 0, count)
	for i := 1; i <= count; i++ {
		records = append(records, &storage.Record{DedupKey: uint64(i), Bytes: fmt.Appendf(nil, "rec-%d", i)})
	}
	_, err = st.Write(context.Background(), records)
	s.Require().NoError(err)

	return st
}

// ReadEach must walk ranges larger than the read cap (default 64) that Read rejects.
func (s *StorageSuite) TestReadEachUnbounded() {
	tests := []struct {
		name  string
		count int
	}{
		{name: "under cap", count: 10},
		{name: "at cap", count: 64},
		{name: "over cap", count: 100},
	}

	for _, actual := range tests {
		s.Run(actual.name, func() {
			st := s.newStorage(actual.count)

			var seen []uint64
			err := st.ReadEach(context.Background(), 1, uint64(actual.count), func(r *storage.Record) error {
				seen = append(seen, r.ID)
				return nil
			})

			s.Require().NoError(err)
			s.Len(seen, actual.count)
		})
	}
}

// ClampRange never extends a range past the ceiling, even when the WAL holds more.
func (s *StorageSuite) TestClampRangeCeiling() {
	tests := []struct {
		expectedErr  error
		name         string
		fromID       uint64
		toID         uint64
		ceiling      uint64
		expectedFrom uint64
		expectedTo   uint64
	}{
		{name: "ceiling above WAL end", fromID: 3, toID: 20, ceiling: 50, expectedFrom: 3, expectedTo: 10},
		{name: "ceiling at WAL end", fromID: 3, toID: 20, ceiling: 10, expectedFrom: 3, expectedTo: 10},
		{name: "ceiling inside range", fromID: 3, toID: 20, ceiling: 6, expectedFrom: 3, expectedTo: 6},
		{name: "zero end resolves to ceiling", fromID: 0, toID: 0, ceiling: 6, expectedFrom: 1, expectedTo: 6},
		{name: "range above ceiling", fromID: 7, toID: 9, ceiling: 6, expectedErr: storage.ErrOutOfBounds},
		{name: "nothing below ceiling", fromID: 1, toID: 5, ceiling: 0, expectedErr: storage.ErrOutOfBounds},
	}

	st := s.newStorage(10)
	for _, tc := range tests {
		s.Run(tc.name, func() {
			// first=1 from the preload; last mirrors the old min(WAL last, ceiling).
			last := min(uint64(10), tc.ceiling)
			actualFrom, actualTo, err := st.ClampRange(tc.fromID, tc.toID, 1, last)
			if tc.expectedErr != nil {
				s.Require().ErrorIs(err, tc.expectedErr)

				return
			}

			s.Require().NoError(err)
			s.Equal(tc.expectedFrom, actualFrom)
			s.Equal(tc.expectedTo, actualTo)
		})
	}
}

// ClampBatch clamps like ClampRange and also ends the range after at most the
// max read batch size records.
func (s *StorageSuite) TestClampBatch() {
	tests := []struct {
		expectedErr  error
		name         string
		fromID       uint64
		toID         uint64
		ceiling      uint64
		expectedFrom uint64
		expectedTo   uint64
	}{
		{name: "range within batch size", fromID: 3, toID: 5, ceiling: 10, expectedFrom: 3, expectedTo: 5},
		{name: "range of exactly batch size", fromID: 3, toID: 6, ceiling: 10, expectedFrom: 3, expectedTo: 6},
		{name: "range longer than batch size", fromID: 1, toID: 100, ceiling: 10, expectedFrom: 1, expectedTo: 4},
		{name: "huge end id", fromID: 2, toID: ^uint64(0), ceiling: 10, expectedFrom: 2, expectedTo: 5},
		{name: "ceiling inside batch", fromID: 5, toID: 100, ceiling: 6, expectedFrom: 5, expectedTo: 6},
		{name: "zero sentinels", fromID: 0, toID: 0, ceiling: 10, expectedFrom: 1, expectedTo: 4},
		{name: "range above ceiling", fromID: 7, toID: 9, ceiling: 6, expectedErr: storage.ErrOutOfBounds},
	}

	st := s.newStorage(10, storage.WithMaxReadBatchSize(4))
	s.Equal(uint64(4), st.MaxBatchRecords())
	for _, tc := range tests {
		s.Run(tc.name, func() {
			last := min(uint64(10), tc.ceiling)
			actualFrom, actualTo, err := st.ClampBatch(tc.fromID, tc.toID, 1, last)
			if tc.expectedErr != nil {
				s.Require().ErrorIs(err, tc.expectedErr)

				return
			}

			s.Require().NoError(err)
			s.Equal(tc.expectedFrom, actualFrom)
			s.Equal(tc.expectedTo, actualTo)
		})
	}
}

// ClampReadRange needs both IDs set, clamps like ClampRange and refuses, rather
// than cuts short, a clamped range longer than the max range records.
func (s *StorageSuite) TestClampReadRange() {
	tests := []struct {
		expectedErr  error
		name         string
		fromID       uint64
		toID         uint64
		ceiling      uint64
		expectedFrom uint64
		expectedTo   uint64
	}{
		{name: "range within limit", fromID: 3, toID: 5, ceiling: 10, expectedFrom: 3, expectedTo: 5},
		{name: "range of exactly the limit", fromID: 3, toID: 6, ceiling: 10, expectedFrom: 3, expectedTo: 6},
		{name: "range one past the limit", fromID: 3, toID: 7, ceiling: 10, expectedErr: storage.ErrTooLongRangeToRead},
		{name: "huge end id over the limit", fromID: 2, toID: ^uint64(0), ceiling: 10, expectedErr: storage.ErrTooLongRangeToRead},
		{name: "within limit once clamped", fromID: 5, toID: 100, ceiling: 6, expectedFrom: 5, expectedTo: 6},
		{name: "zero start", fromID: 0, toID: 2, ceiling: 10, expectedErr: storage.ErrZeroRangeBound},
		{name: "zero end", fromID: 9, toID: 0, ceiling: 10, expectedErr: storage.ErrZeroRangeBound},
		{name: "zero start and end", fromID: 0, toID: 0, ceiling: 10, expectedErr: storage.ErrZeroRangeBound},
		{name: "range above ceiling", fromID: 7, toID: 9, ceiling: 6, expectedErr: storage.ErrOutOfBounds},
	}

	st := s.newStorage(10, storage.WithMaxRangeRecords(4))
	for _, tc := range tests {
		s.Run(tc.name, func() {
			last := min(uint64(10), tc.ceiling)
			actualFrom, actualTo, err := st.ClampReadRange(tc.fromID, tc.toID, 1, last)
			if tc.expectedErr != nil {
				s.Require().ErrorIs(err, tc.expectedErr)

				return
			}

			s.Require().NoError(err)
			s.Equal(tc.expectedFrom, actualFrom)
			s.Equal(tc.expectedTo, actualTo)
		})
	}
}

// Without WithMaxRangeRecords, ClampReadRange allows DefaultMaxRangeRecords.
func (s *StorageSuite) TestClampReadRangeDefault() {
	const total = storage.DefaultMaxRangeRecords + 1
	st := s.newStorage(total)

	_, actualTo, err := st.ClampReadRange(1, storage.DefaultMaxRangeRecords, 1, total)
	s.Require().NoError(err)
	s.Equal(uint64(storage.DefaultMaxRangeRecords), actualTo)

	_, _, err = st.ClampReadRange(1, total, 1, total)
	s.Require().ErrorIs(err, storage.ErrTooLongRangeToRead)
}

// The batch read cap still applies to Read.
func (s *StorageSuite) TestReadStillCapped() {
	st := s.newStorage(100)

	_, err := st.Read(context.Background(), 1, 100)
	s.Require().ErrorIs(err, storage.ErrTooLongRangeToRead)
}

// newDedupStorage opens an empty storage whose dedup keys last a minute and
// whose WAL rejects records over 1 KiB.
func (s *StorageSuite) newDedupStorage() *storage.Storage {
	s.T().Helper()

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir, wal.WithMaxRecordSize(1024))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(time.Minute)))
	s.Require().NoError(err)

	return st
}

// A failed Write leaves no dedup keys behind, so a retry with the same keys is written.
func (s *StorageSuite) TestWriteRetryAfterFailure() {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		ctx         context.Context
		expectedErr error
		name        string
		records     []*storage.Record
	}{
		{
			name:        "invalid second record",
			ctx:         context.Background(),
			records:     []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}, {DedupKey: 2}},
			expectedErr: storage.ErrEmptyRecord,
		},
		{
			name:        "canceled context",
			ctx:         canceled,
			records:     []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}, {DedupKey: 2, Bytes: []byte("b")}},
			expectedErr: context.Canceled,
		},
		{
			name:        "append error",
			ctx:         context.Background(),
			records:     []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}, {DedupKey: 2, Bytes: bytes.Repeat([]byte("b"), 2048)}},
			expectedErr: wal.ErrRecordTooLarge,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			st := s.newDedupStorage()

			_, err := st.Write(tc.ctx, tc.records)
			s.Require().ErrorIs(err, tc.expectedErr)

			actual, err := st.Write(context.Background(), []*storage.Record{
				{DedupKey: 1, Bytes: []byte("a")},
				{DedupKey: 2, Bytes: []byte("b")},
			})
			s.Require().NoError(err)
			s.Equal(uint64(2), actual.WrittenCount)
			s.Equal(uint64(0), actual.DuplicatesCount)
			s.Len(actual.IDs, 2)
		})
	}
}

// A dedup key of 0 is refused, and nothing is written. Clients' receive-limit
// headroom (grpc_max_recv_msg_size + 10 bytes) relies on every stored record
// having been sent with a non-zero key, which takes at least 1 byte.
func (s *StorageSuite) TestWriteRefusesZeroDedupKey() {
	st := s.newDedupStorage()

	_, err := st.Write(context.Background(), []*storage.Record{{DedupKey: 0, Bytes: []byte("a")}})
	s.Require().ErrorIs(err, storage.ErrEmptyDedupKey)

	first, last := st.Range()
	s.Equal(uint64(0), first)
	s.Equal(uint64(0), last)
}

// Writers racing with the same key: exactly one is written.
func (s *StorageSuite) TestWriteSameKeyConcurrently() {
	const writers = 16

	st := s.newDedupStorage()

	var (
		wg                sync.WaitGroup
		mux               sync.Mutex
		actualWritten     uint64
		actualDuplicates  uint64
		actualWriteErrors int
	)
	for range writers {
		wg.Go(func() {
			res, err := st.Write(context.Background(), []*storage.Record{{DedupKey: 42, Bytes: []byte("x")}})

			mux.Lock()
			defer mux.Unlock()

			if err != nil {
				actualWriteErrors++

				return
			}

			actualWritten += res.WrittenCount
			actualDuplicates += res.DuplicatesCount
		})
	}
	wg.Wait()

	s.Equal(0, actualWriteErrors)
	s.Equal(uint64(1), actualWritten)
	s.Equal(uint64(writers-1), actualDuplicates)
}

// Duplicates inside a batch and against earlier batches are counted and skipped.
func (s *StorageSuite) TestWriteCountsDuplicates() {
	tests := []struct {
		name               string
		keys               []uint64
		expectedWritten    uint64
		expectedDuplicates uint64
		expectedBytes      uint64
	}{
		{name: "repeated in batch", keys: []uint64{1, 1, 2}, expectedWritten: 2, expectedDuplicates: 1, expectedBytes: 2},
		{name: "seen in earlier batch", keys: []uint64{1, 3}, expectedWritten: 1, expectedDuplicates: 1, expectedBytes: 1},
		{name: "all seen", keys: []uint64{2, 3}, expectedWritten: 0, expectedDuplicates: 2, expectedBytes: 0},
	}

	st := s.newDedupStorage()
	for _, tc := range tests {
		s.Run(tc.name, func() {
			records := make([]*storage.Record, 0, len(tc.keys))
			for _, key := range tc.keys {
				records = append(records, &storage.Record{DedupKey: key, Bytes: []byte("x")})
			}

			actual, err := st.Write(context.Background(), records)
			s.Require().NoError(err)
			s.Equal(tc.expectedWritten, actual.WrittenCount)
			s.Equal(tc.expectedDuplicates, actual.DuplicatesCount)
			s.Equal(tc.expectedBytes, actual.WrittenBytes)
			s.Len(actual.IDs, int(tc.expectedWritten))
		})
	}
}

package storage

import (
	"context"
	"testing"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
)

type TimeRangeSuite struct {
	suite.Suite
}

func TestTimeRangeSuite(t *testing.T) {
	suite.Run(t, new(TimeRangeSuite))
}

// timeBase is when the records of these tests start; at is seconds after it.
var timeBase = time.Unix(1_000_000, 0)

func at(seconds int) time.Time { return timeBase.Add(time.Duration(seconds) * time.Second) }

// hookCtx runs hook every time a scan checks it: once per record, right after
// the record is read.
type hookCtx struct {
	context.Context
	hook func()
}

func (c hookCtx) Done() <-chan struct{} {
	c.hook()

	return c.Context.Done()
}

func (s *TimeRangeSuite) open(dir string, opts ...wal.Option) (st *Storage, closeWAL func()) {
	s.T().Helper()

	w, _, err := wal.Open(dir, opts...)
	s.Require().NoError(err)
	closed := false
	closeWAL = func() {
		if !closed {
			closed = true
			_ = w.Close()
		}
	}
	s.T().Cleanup(closeWAL)

	st, err = New(context.Background(), WithWAL(w), WithDir(dir), WithDeduplicator(dedup.New(0)))
	s.Require().NoError(err)

	return st, closeWAL
}

// write writes one record at each of the given seconds, in turn.
func (s *TimeRangeSuite) write(st *Storage, seconds ...int) {
	s.T().Helper()

	for _, second := range seconds {
		st.clock.now = fakeClock(at(second))
		_, err := st.Write(context.Background(), []*Record{{DedupKey: 1, Bytes: []byte("x")}})
		s.Require().NoError(err)
	}
}

// upTo returns the seconds 1 to n, so record n is written at second n.
func upTo(n int) []int {
	seconds := make([]int, 0, n)
	for i := range n {
		seconds = append(seconds, i+1)
	}

	return seconds
}

// The range holds every record written from start to end, both included, and
// is the same after a restart.
func (s *TimeRangeSuite) TestFindTimeRange() {
	// Records 2-4 share a write time: the clock went back after record 2.
	seconds := []int{10, 20, 15, 20, 30}

	tests := []struct {
		name         string
		start        time.Time
		end          time.Time
		expectedFrom uint64
		expectedTo   uint64
	}{
		{name: "since before the first", start: at(0), expectedFrom: 1, expectedTo: 5},
		{name: "since the first", start: at(10), expectedFrom: 1, expectedTo: 5},
		{name: "since between records", start: at(11), expectedFrom: 2, expectedTo: 5},
		{name: "since the last", start: at(30), expectedFrom: 5, expectedTo: 5},
		{name: "since after the last", start: at(31)},
		{name: "all", start: at(0), end: at(40), expectedFrom: 1, expectedTo: 5},
		{name: "start and end on a shared time", start: at(20), end: at(20), expectedFrom: 2, expectedTo: 4},
		{name: "end just before a record", start: at(10), end: at(20).Add(-1), expectedFrom: 1, expectedTo: 1},
		{name: "end on the last", start: at(21), end: at(30), expectedFrom: 5, expectedTo: 5},
		{name: "between records", start: at(21), end: at(29)},
		{name: "before the first", start: at(0), end: at(9)},
	}

	dir := s.T().TempDir()
	st, closeWAL := s.open(dir)
	s.write(st, seconds...)

	for _, restarted := range []bool{false, true} {
		if restarted {
			closeWAL()
			st, _ = s.open(dir)
		}
		for _, tc := range tests {
			name := tc.name
			if restarted {
				name += ", restarted"
			}
			s.Run(name, func() {
				first, last := st.Range()
				from, to, err := st.FindTimeRange(context.Background(), first, last, tc.start, tc.end)
				s.Require().NoError(err)
				s.Equal(tc.expectedFrom, from)
				s.Equal(tc.expectedTo, to)
			})
		}
	}
}

// Records from before the header existed have no write time and are never
// found, not even from the zero time they read as; nor is anything in an empty
// WAL.
func (s *TimeRangeSuite) TestFindTimeRangeWithoutWriteTimes() {
	tests := []struct {
		name         string
		legacy       int
		timed        []int
		expectedFrom uint64
		expectedTo   uint64
	}{
		{name: "empty"},
		{name: "only old records", legacy: 3},
		{name: "old and timed records", legacy: 3, timed: []int{10, 20}, expectedFrom: 4, expectedTo: 5},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			w, _, err := wal.Open(dir)
			s.Require().NoError(err)
			for range tc.legacy {
				_, err = w.Append(context.Background(), []byte("old"))
				s.Require().NoError(err)
			}
			s.Require().NoError(w.Close())

			st, _ := s.open(dir)
			s.write(st, tc.timed...)

			first, last := st.Range()
			from, to, err := st.FindTimeRange(context.Background(), first, last, time.Time{}, time.Time{})
			s.Require().NoError(err)
			s.Equal(tc.expectedFrom, from)
			s.Equal(tc.expectedTo, to)
		})
	}
}

// A canceled context ends the search with its error.
func (s *TimeRangeSuite) TestFindTimeRangeCanceled() {
	st, _ := s.open(s.T().TempDir())
	s.write(st, 10, 20)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := st.FindTimeRange(ctx, 1, 2, at(0), time.Time{})
	s.ErrorIs(err, context.Canceled)
}

// A Delete during the search takes away records it already looked at; the read
// that follows then starts at the first record still there.
func (s *TimeRangeSuite) TestDeleteDuringSearch() {
	st, _ := s.open(s.T().TempDir())
	s.write(st, upTo(60)...)

	deleted := false
	ctx := hookCtx{Context: context.Background(), hook: func() {
		if !deleted {
			deleted = true
			s.NoError(st.Del(context.Background(), 40))
		}
	}}
	from, to, err := st.FindTimeRange(ctx, 1, 60, at(20), at(50))
	s.Require().NoError(err)
	s.Require().True(deleted)
	s.Equal(uint64(50), to)

	var actual []uint64
	err = st.ReadTimed(context.Background(), from, to, false, func(r *TimedRecord) bool {
		s.True(r.WrittenAt.Equal(at(int(r.ID))))
		actual = append(actual, r.ID)

		return true
	})
	s.Require().NoError(err)
	s.Require().Len(actual, 11)
	s.Equal(uint64(40), actual[0])
	s.Equal(uint64(50), actual[10])
}

// ReadTimed never leaves out a deleted record without an error, except at the
// start of a read that does not continue another.
func (s *TimeRangeSuite) TestReadTimedAfterDelete() {
	tests := []struct {
		name        string
		from        uint64
		to          uint64
		resumed     bool
		expectedIDs []uint64
		expectedErr error
	}{
		{name: "first read, start deleted", from: 3, to: 7, expectedIDs: []uint64{6, 7}},
		{name: "first read, all deleted", from: 1, to: 4},
		{name: "resumed, start deleted", from: 3, to: 7, resumed: true, expectedErr: ErrOutOfBounds},
		{name: "resumed, all deleted", from: 1, to: 4, resumed: true, expectedErr: ErrOutOfBounds},
		{name: "resumed, start still there", from: 6, to: 7, resumed: true, expectedIDs: []uint64{6, 7}},
	}

	st, _ := s.open(s.T().TempDir())
	s.write(st, upTo(8)...)
	s.Require().NoError(st.Del(context.Background(), 6))

	for _, tc := range tests {
		s.Run(tc.name, func() {
			var actual []uint64
			err := st.ReadTimed(context.Background(), tc.from, tc.to, tc.resumed, func(r *TimedRecord) bool {
				actual = append(actual, r.ID)
				return true
			})
			s.Require().ErrorIs(err, tc.expectedErr)
			s.Equal(tc.expectedIDs, actual)
		})
	}
}

// A Delete while the read runs, past the record it is at, ends it with an
// error instead of leaving a hole in the records.
func (s *TimeRangeSuite) TestDeleteDuringRead() {
	// One record per segment file, so the deleted ones are gone from the disk.
	st, _ := s.open(s.T().TempDir(), wal.WithMaxSegmentSize(1))
	s.write(st, upTo(8)...)

	var actual []uint64
	err := st.ReadTimed(context.Background(), 1, 8, false, func(r *TimedRecord) bool {
		if r.ID == 1 {
			s.NoError(st.Del(context.Background(), 6))
		}
		actual = append(actual, r.ID)

		return true
	})
	s.Require().ErrorIs(err, ErrOutOfBounds)
	s.Equal([]uint64{1}, actual)
}

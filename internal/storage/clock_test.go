package storage

import (
	"context"
	"testing"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
)

type ClockSuite struct {
	suite.Suite
}

func TestClockSuite(t *testing.T) {
	suite.Run(t, new(ClockSuite))
}

// fakeClock returns the given wall times in turn, then repeats the last one.
func fakeClock(times ...time.Time) func() time.Time {
	return func() time.Time {
		at := times[0]
		if len(times) > 1 {
			times = times[1:]
		}

		return at
	}
}

// open opens the WAL in dir and a storage on it with a dedup window of a
// minute. The WAL is closed when the test ends, or earlier through closeWAL.
func (s *ClockSuite) open(dir string) (st *Storage, d *dedup.Deduplicator, closeWAL func()) {
	s.T().Helper()

	w, _, err := wal.Open(dir)
	s.Require().NoError(err)

	closed := false
	closeWAL = func() {
		if !closed {
			closed = true
			_ = w.Close()
		}
	}
	s.T().Cleanup(closeWAL)

	d = dedup.New(time.Minute)
	st, err = New(context.Background(), WithWAL(w), WithDir(dir), WithDeduplicator(d))
	s.Require().NoError(err)

	return st, d, closeWAL
}

// writeOne writes one record with key and returns its stored write time.
func (s *ClockSuite) writeOne(st *Storage, key uint64) time.Time {
	s.T().Helper()

	res, err := st.Write(context.Background(), []*Record{{DedupKey: key, Bytes: []byte("x")}})
	s.Require().NoError(err)
	s.Require().Len(res.IDs, 1)

	at, err := st.writtenAt(context.Background(), res.IDs[0])
	s.Require().NoError(err)

	return at
}

// The write clock never hands out a time earlier than the last one, while the
// wall clock goes back, stands still or goes forward.
func (s *ClockSuite) TestNextNeverGoesBack() {
	base := time.Unix(1_000_000, 0)

	tests := []struct {
		name     string
		last     time.Time
		readings []time.Time
		expected []time.Time
	}{
		{
			name:     "forward",
			readings: []time.Time{base, base.Add(time.Second)},
			expected: []time.Time{base, base.Add(time.Second)},
		},
		{
			name:     "back then caught up",
			readings: []time.Time{base, base.Add(-time.Hour), base.Add(-time.Minute), base.Add(time.Second)},
			expected: []time.Time{base, base, base, base.Add(time.Second)},
		},
		{
			name:     "behind the last stored time",
			last:     base,
			readings: []time.Time{base.Add(-time.Hour), base.Add(time.Second)},
			expected: []time.Time{base, base.Add(time.Second)},
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			clock := writeClock{now: fakeClock(tc.readings...), last: tc.last}

			actual := make([]time.Time, 0, len(tc.readings))
			for range tc.readings {
				actual = append(actual, clock.next())
			}

			s.Equal(tc.expected, actual)
		})
	}
}

// A clock that went back for a while during writes, then was corrected, no
// longer makes startup forget recent keys: before the write clock, keys 1-4
// below were forgotten after a restart and only key 5 was remembered.
func (s *ClockSuite) TestRestartAfterClockRollback() {
	dir := s.T().TempDir()
	now := time.Now()

	st, _, closeWAL := s.open(dir)
	st.clock.now = fakeClock(
		now.Add(-10*time.Second),
		now.Add(-2*time.Hour),
		now.Add(-2*time.Hour),
		now.Add(-2*time.Hour),
		now.Add(-5*time.Second),
	)
	for key := uint64(1); key <= 5; key++ {
		s.writeOne(st, key)
	}
	closeWAL()

	_, d, _ := s.open(dir)

	tests := []struct {
		name string
		key  uint64
	}{
		{name: "written before the rollback", key: 1},
		{name: "first written while behind", key: 2},
		{name: "last written while behind", key: 4},
		{name: "written after the correction", key: 5},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			s.Require().ErrorIs(d.Try(tc.key), dedup.ErrDuplicate)
		})
	}
}

// After a restart the write clock starts at the newest record's write time, so
// a clock that is now behind cannot stamp a record earlier than that one.
func (s *ClockSuite) TestRestartStartsAtNewestRecord() {
	dir := s.T().TempDir()
	now := time.Now()

	st, _, closeWAL := s.open(dir)
	st.clock.now = fakeClock(now.Add(time.Hour))
	expected := s.writeOne(st, 1)
	closeWAL()

	st, _, _ = s.open(dir)
	st.clock.now = fakeClock(now)

	actual := s.writeOne(st, 2)
	s.True(actual.Equal(expected), "expected %v, got %v", expected, actual)
}

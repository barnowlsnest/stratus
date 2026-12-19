package dedup

import (
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type DedupSuite struct {
	suite.Suite
}

func TestDedupSuite(t *testing.T) {
	suite.Run(t, new(DedupSuite))
}

func (s *DedupSuite) TestTry() {
	d := New(1 * time.Second)
	s.Require().NoError(d.Try(1))
	s.Require().ErrorIs(d.Try(1), ErrDuplicate)
	<-time.After(500 * time.Millisecond)
	s.Require().ErrorIs(d.Try(1), ErrDuplicate)
	<-time.After(600 * time.Millisecond)
	s.Require().NoError(d.Try(1))
}

// Keys expire in the order they were added, each ttl after its own first Try,
// and an expired key is accepted again.
func (s *DedupSuite) TestTryExpiresInOrder() {
	const ttl = 200 * time.Millisecond

	d := New(ttl)
	s.Require().NoError(d.Try(1))
	s.Require().NoError(d.Try(2))
	<-time.After(ttl / 2)
	s.Require().NoError(d.Try(3))
	<-time.After(ttl/2 + 20*time.Millisecond)

	tests := []struct {
		expected error
		name     string
		key      uint64
	}{
		{name: "first key expired", key: 1, expected: nil},
		{name: "second key expired", key: 2, expected: nil},
		{name: "newer key still remembered", key: 3, expected: ErrDuplicate},
		{name: "re-added key remembered", key: 1, expected: ErrDuplicate},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual := d.Try(tc.key)
			if tc.expected == nil {
				s.Require().NoError(actual)

				return
			}

			s.Require().ErrorIs(actual, tc.expected)
		})
	}
}

// TryAll keeps each key not remembered yet, including only the first copy of a
// key repeated in the batch.
func (s *DedupSuite) TestTryAll() {
	tests := []struct {
		name     string
		keys     []uint64
		expected []bool
	}{
		{name: "new keys", keys: []uint64{1, 2}, expected: []bool{true, true}},
		{name: "remembered and new", keys: []uint64{2, 3}, expected: []bool{false, true}},
		{name: "repeated in batch", keys: []uint64{4, 4, 5}, expected: []bool{true, false, true}},
	}

	d := New(time.Minute)
	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual := make([]bool, len(tc.keys))
			d.TryAll(tc.keys, actual)
			s.Equal(tc.expected, actual)
		})
	}
}

// Forget makes only the given keys acceptable again.
func (s *DedupSuite) TestForget() {
	d := New(time.Minute)
	d.TryAll([]uint64{1, 2, 3}, make([]bool, 3))
	d.Forget([]uint64{1, 3, 9})

	tests := []struct {
		expected error
		name     string
		key      uint64
	}{
		{name: "forgotten key accepted", key: 1, expected: nil},
		{name: "other key remembered", key: 2, expected: ErrDuplicate},
		{name: "last forgotten key accepted", key: 3, expected: nil},
		{name: "unknown key accepted", key: 9, expected: nil},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual := d.Try(tc.key)
			if tc.expected == nil {
				s.Require().NoError(actual)

				return
			}

			s.Require().ErrorIs(actual, tc.expected)
		})
	}
}

// A key remembered again after Forget lasts its own ttl, not the forgotten one's.
func (s *DedupSuite) TestForgetThenRetryKeepsNewExpiry() {
	const ttl = 200 * time.Millisecond

	d := New(ttl)
	s.Require().NoError(d.Try(1))
	d.Forget([]uint64{1})
	<-time.After(ttl / 2)
	s.Require().NoError(d.Try(1))
	<-time.After(ttl/2 + 20*time.Millisecond)

	actual := d.Try(1)
	s.Require().ErrorIs(actual, ErrDuplicate)
}

// With a ttl of zero or less dedup is off: TryAll keeps every key, also one
// repeated in the batch, as Try does.
func (s *DedupSuite) TestTryAllDisabled() {
	tests := []struct {
		name     string
		ttl      time.Duration
		keys     []uint64
		expected []bool
	}{
		{name: "zero ttl", ttl: 0, keys: []uint64{1, 1, 2}, expected: []bool{true, true, true}},
		{name: "negative ttl", ttl: -time.Second, keys: []uint64{1, 1}, expected: []bool{true, true}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			d := New(tc.ttl)
			actual := make([]bool, len(tc.keys))
			d.TryAll(tc.keys, actual)
			s.Equal(tc.expected, actual)

			again := make([]bool, len(tc.keys))
			d.TryAll(tc.keys, again)
			s.Equal(tc.expected, again)
		})
	}
}

// Forget drops entries spread through added and keeps the rest in expiry order,
// so the remaining keys still expire.
func (s *DedupSuite) TestForgetKeepsOrder() {
	const ttl = 100 * time.Millisecond

	d := New(ttl)
	d.TryAll([]uint64{1, 2, 3, 4, 5}, make([]bool, 5))
	d.Forget([]uint64{2, 4})
	s.Equal([]uint64{1, 3, 5}, addedKeys(d))

	<-time.After(ttl + 20*time.Millisecond)
	actual := make([]bool, 3)
	d.TryAll([]uint64{1, 3, 5}, actual)
	s.Equal([]bool{true, true, true}, actual)
}

func addedKeys(d *Deduplicator) []uint64 {
	keys := make([]uint64, 0, len(d.added))
	for _, entry := range d.added {
		keys = append(keys, entry.key)
	}

	return keys
}

// Restore remembers a key for what is left of its ttl after writtenAt: a key
// past its ttl is accepted, and one written in the future keeps the full ttl.
func (s *DedupSuite) TestRestore() {
	const ttl = time.Minute

	now := time.Now()
	tests := []struct {
		expected  error
		name      string
		ttl       time.Duration
		writtenAt time.Time
	}{
		{name: "inside ttl", ttl: ttl, writtenAt: now.Add(-ttl / 2), expected: ErrDuplicate},
		{name: "past ttl", ttl: ttl, writtenAt: now.Add(-2 * ttl), expected: nil},
		{name: "in the future", ttl: ttl, writtenAt: now.Add(time.Hour), expected: ErrDuplicate},
		{name: "dedup off", ttl: 0, writtenAt: now, expected: nil},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			d := New(tc.ttl)
			d.Restore(1, tc.writtenAt)

			actual := d.Try(1)
			if tc.expected == nil {
				s.Require().NoError(actual)

				return
			}

			s.Require().ErrorIs(actual, tc.expected)
		})
	}
}

// Restored keys stay in expiry order even when restored out of it, a key
// restored twice keeps the later expiry, and each expires when its ttl is up.
func (s *DedupSuite) TestRestoreKeepsOrder() {
	const ttl = 200 * time.Millisecond

	now := time.Now()
	d := New(ttl)
	d.Restore(1, now.Add(-ttl/4))
	d.Restore(2, now.Add(-ttl/2))
	d.Restore(3, now.Add(-ttl/2))
	d.Restore(3, now)
	s.Equal([]uint64{2, 1, 3}, addedKeys(d))

	<-time.After(ttl/2 + 20*time.Millisecond)
	actual := make([]bool, 3)
	d.TryAll([]uint64{1, 2, 3}, actual)
	s.Equal([]bool{false, true, false}, actual)
}

// Keys restored with one write time, as every record of one write has, get
// one expiry and stay in the order they were restored, so each restore
// appends instead of inserting mid-list.
func (s *DedupSuite) TestRestoreSameTimeAppends() {
	const count = 10_000

	tests := []struct {
		name      string
		writtenAt time.Time
	}{
		{name: "in the past", writtenAt: time.Now().Add(-time.Second)},
		{name: "after start", writtenAt: time.Now().Add(time.Millisecond)},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			d := New(time.Minute)
			expected := make([]uint64, 0, count)
			for key := uint64(1); key <= count; key++ {
				d.Restore(key, tc.writtenAt)
				expected = append(expected, key)
			}

			s.Equal(expected, addedKeys(d))
			for _, entry := range d.added {
				s.Require().Equal(d.added[0].expiresAt, entry.expiresAt)
			}
		})
	}
}

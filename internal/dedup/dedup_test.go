package dedup

import (
	"fmt"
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

// RestoreAll remembers a key for what is left of its ttl after WrittenAt: a key
// past its ttl is accepted, and one written in the future keeps the full ttl.
func (s *DedupSuite) TestRestoreAll() {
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
			d.RestoreAll([]Restored{{Key: 1, WrittenAt: tc.writtenAt}})

			actual := d.Try(1)
			if tc.expected == nil {
				s.Require().NoError(actual)

				return
			}

			s.Require().ErrorIs(actual, tc.expected)
		})
	}
}

// Restored keys end up in expiry order whatever order they are listed in, a
// key listed twice keeps the later expiry, and each expires when its ttl is up.
func (s *DedupSuite) TestRestoreAllKeepsOrder() {
	const ttl = 200 * time.Millisecond

	now := time.Now()
	d := New(ttl)
	d.RestoreAll([]Restored{
		{Key: 1, WrittenAt: now.Add(-ttl / 4)},
		{Key: 2, WrittenAt: now.Add(-ttl / 2)},
		{Key: 3, WrittenAt: now.Add(-ttl / 2)},
		{Key: 3, WrittenAt: now},
	})
	s.Equal([]uint64{2, 1, 3}, addedKeys(d))

	<-time.After(ttl/2 + 20*time.Millisecond)
	actual := make([]bool, 3)
	d.TryAll([]uint64{1, 2, 3}, actual)
	s.Equal([]bool{false, true, false}, actual)
}

// Keys restored with one write time, as every record of one write has, get one
// expiry and keep the order they were listed in. The write time is taken after
// New, so it is never in the future and never clamped to a moving now.
func (s *DedupSuite) TestRestoreAllSameTime() {
	const count = 10_000

	tests := []struct {
		name   string
		offset time.Duration
	}{
		{name: "before start", offset: -time.Second},
		{name: "after start", offset: 0},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			d := New(time.Minute)
			writtenAt := time.Now().Add(tc.offset)

			entries := make([]Restored, 0, count)
			expected := make([]uint64, 0, count)
			for key := uint64(1); key <= count; key++ {
				entries = append(entries, Restored{Key: key, WrittenAt: writtenAt})
				expected = append(expected, key)
			}
			d.RestoreAll(entries)

			s.Equal(expected, addedKeys(d))
			for _, entry := range d.added {
				s.Require().Equal(d.added[0].expiresAt, entry.expiresAt)
			}
		})
	}
}

// Keys repeated across the window, as a WAL written with dedup off holds, are
// remembered once each with the latest expiry; a key remembered before the
// restore keeps the later of its two expiries.
func (s *DedupSuite) TestRestoreAllRepeatedKeys() {
	const count = 1_000

	tests := []struct {
		name      string
		remember  []uint64
		expected  int
		keepTried bool
	}{
		{name: "two passes", expected: count},
		{name: "key tried before", remember: []uint64{1}, expected: count, keepTried: true},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			d := New(time.Minute)
			for _, key := range tc.remember {
				s.Require().NoError(d.Try(key))
			}
			triedExpiry := time.Duration(0)
			if len(d.added) > 0 {
				triedExpiry = d.added[0].expiresAt
			}

			older, newer := time.Now().Add(-2*time.Second), time.Now().Add(-time.Second)
			entries := make([]Restored, 0, 2*count)
			for _, writtenAt := range []time.Time{older, newer} {
				for key := uint64(1); key <= count; key++ {
					entries = append(entries, Restored{Key: key, WrittenAt: writtenAt})
				}
			}
			d.RestoreAll(entries)

			s.Len(d.added, tc.expected)
			s.Len(d.keys, tc.expected)
			expectedExpiry := newer.Sub(d.start) + d.ttl
			for _, entry := range d.added {
				if tc.keepTried && entry.key == 1 {
					s.Equal(triedExpiry, entry.expiresAt)

					continue
				}

				s.Require().Equal(expectedExpiry, entry.expiresAt)
			}
		})
	}
}

// BenchmarkRestoreAllRepeated restores two passes over n keys; time per op
// grows about in step with n, where restoring key by key grew with n squared.
func BenchmarkRestoreAllRepeated(b *testing.B) {
	for _, n := range []int{10_000, 40_000} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			base := time.Now().Add(-time.Minute)
			entries := make([]Restored, 0, 2*n)
			for pass := range 2 {
				for key := 1; key <= n; key++ {
					entries = append(entries, Restored{Key: uint64(key), WrittenAt: base.Add(time.Duration(pass) * time.Second)})
				}
			}

			for b.Loop() {
				New(time.Hour).RestoreAll(entries)
			}
		})
	}
}

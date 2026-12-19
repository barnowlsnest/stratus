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

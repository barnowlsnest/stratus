package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
)

type HookSuite struct {
	suite.Suite
}

func TestHookSuite(t *testing.T) {
	suite.Run(t, new(HookSuite))
}

// Abort forgets only the keys its Prepare remembered: a key that was already
// remembered, or repeated in the batch, stays a duplicate of the earlier write.
func (s *HookSuite) TestAbortForgetsOnlyKeptKeys() {
	dup := dedup.New(time.Minute)
	s.Require().NoError(dup.Try(1))

	hook := &dedupHook{
		dup:    dup,
		clock:  &writeClock{now: time.Now},
		failed: context.Background(),
		keys:   []uint64{1, 2, 2, 3},
		payloads: [][]byte{
			encodeRecord(1, []byte("a")),
			encodeRecord(2, []byte("bb")),
			encodeRecord(2, []byte("bb")),
			encodeRecord(3, []byte("ccc")),
		},
	}

	actualKeep := hook.Prepare()
	s.Equal([]bool{false, true, false, true}, actualKeep)
	s.Equal(uint64(2), hook.duplicates)
	s.Equal(uint64(5), hook.writtenBytes)

	hook.Abort()

	tests := []struct {
		expected error
		name     string
		key      uint64
	}{
		{name: "key remembered before stays", key: 1, expected: dedup.ErrDuplicate},
		{name: "kept key forgotten", key: 2, expected: nil},
		{name: "last kept key forgotten", key: 3, expected: nil},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual := dup.Try(tc.key)
			if tc.expected == nil {
				s.Require().NoError(actual)

				return
			}

			s.Require().ErrorIs(actual, tc.expected)
		})
	}
}

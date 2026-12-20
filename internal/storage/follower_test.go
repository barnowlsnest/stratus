package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"
)

type FollowerSuite struct {
	suite.Suite
}

func TestFollowerSuite(t *testing.T) {
	suite.Run(t, new(FollowerSuite))
}

// The cancellation that ends a subscription when the stream stops is not a
// failure, so it is not logged; every other follower error still is.
func (s *FollowerSuite) TestFollowerFailure() {
	other := errors.New("disk")
	tests := []struct {
		name     string
		err      error
		expected error
	}{
		{name: "no error", err: nil, expected: nil},
		{name: "stream stopped", err: context.Canceled, expected: nil},
		{name: "stream stopped, wrapped", err: fmt.Errorf("follow: %w", context.Canceled), expected: nil},
		{name: "wal closed", err: wal.ErrClosed, expected: wal.ErrClosed},
		{name: "truncated", err: wal.ErrTruncated, expected: wal.ErrTruncated},
		{name: "deadline", err: context.DeadlineExceeded, expected: context.DeadlineExceeded},
		{name: "other", err: other, expected: other},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual := followerFailure(tc.err)
			if tc.expected == nil {
				s.NoError(actual)
				return
			}
			s.ErrorIs(actual, tc.expected)
		})
	}
}

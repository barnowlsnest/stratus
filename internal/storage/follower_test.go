package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
)

const feedTimeout = 5 * time.Second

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

// A subscription reports why its feed ended once Records is closed: a record it
// cannot decode is a failure, a canceled context is a normal stop.
func (s *FollowerSuite) TestSubscriptionErr() {
	tests := []struct {
		name     string
		end      func(cancel context.CancelFunc, w *wal.WAL) error
		expected error
	}{
		{
			name: "bad record",
			end: func(_ context.CancelFunc, w *wal.WAL) error {
				_, err := w.Append(context.Background(), []byte("no header"))
				return err
			},
			expected: ErrBadRecordHeader,
		},
		{
			name: "context canceled",
			end: func(cancel context.CancelFunc, _ *wal.WAL) error {
				cancel()
				return nil
			},
			expected: nil,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			w, _, err := wal.Open(dir)
			s.Require().NoError(err)
			s.T().Cleanup(func() { _ = w.Close() })

			st, err := New(context.Background(), WithWAL(w), WithDir(dir), WithDeduplicator(dedup.New(0)))
			s.Require().NoError(err)
			_, err = st.Write(context.Background(), []*Record{{DedupKey: 1, Bytes: []byte("ok")}})
			s.Require().NoError(err)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			_, last := st.Range()
			sub, err := st.Subscribe(ctx, last, 1)
			s.Require().NoError(err)
			s.Require().NoError(tc.end(cancel, w))
			s.drain(sub)

			actual := sub.Err()
			if tc.expected == nil {
				s.NoError(actual)
				return
			}
			s.ErrorIs(actual, tc.expected)
		})
	}
}

// drain reads sub until its feed ends.
func (s *FollowerSuite) drain(sub *Subscription) {
	timeout := time.After(feedTimeout)
	for {
		select {
		case _, ok := <-sub.Records():
			if !ok {
				return
			}
		case <-timeout:
			s.FailNow("feed did not end")
		}
	}
}

// Canceling ctx ends a feed blocked sending into a full channel nobody reads:
// the subscriber goroutine returns and the stop is not reported as a failure.
func (s *FollowerSuite) TestSubscriptionStopsWhenBlocked() {
	tests := []struct {
		name   string
		buffer int
	}{
		{name: "buffer of one", buffer: 1},
		{name: "buffer of four", buffer: 4},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			w, _, err := wal.Open(dir)
			s.Require().NoError(err)
			s.T().Cleanup(func() { _ = w.Close() })

			st, err := New(context.Background(), WithWAL(w), WithDir(dir), WithDeduplicator(dedup.New(0)))
			s.Require().NoError(err)
			records := make([]*Record, 0, tc.buffer+2)
			for i := range tc.buffer + 2 {
				records = append(records, &Record{DedupKey: uint64(i + 1), Bytes: []byte("v")})
			}
			_, err = st.Write(context.Background(), records)
			s.Require().NoError(err)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			first, _ := st.Range()
			sub, err := st.Subscribe(ctx, first, tc.buffer)
			s.Require().NoError(err)
			s.Require().Eventually(func() bool { return len(sub.records) == tc.buffer }, feedTimeout, time.Millisecond)
			// Let the feed reach the send of the next record.
			time.Sleep(20 * time.Millisecond)

			cancel()
			waitCtx, waitCancel := context.WithTimeout(context.Background(), feedTimeout)
			defer waitCancel()
			st.WaitSubscribersDone(waitCtx)

			s.Require().NoError(waitCtx.Err(), "feed still blocked in its send")
			s.NoError(sub.Err())
		})
	}
}

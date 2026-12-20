package stream

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/lru"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
)

const feedTimeout = 5 * time.Second

type EndFeedSuite struct {
	suite.Suite
}

func TestEndFeedSuite(t *testing.T) {
	suite.Run(t, new(EndFeedSuite))
}

// An Add that has written its records and waits for them to be cached returns
// ErrFeedStopped when the feed fails: they would never become readable. When
// the feed stops normally it still reports what it wrote.
func (s *EndFeedSuite) TestAddWaitingWhenFeedEnds() {
	tests := []struct {
		name     string
		feedErr  error
		expected error
	}{
		{name: "feed failed", feedErr: errors.New("disk"), expected: ErrFeedStopped},
		{name: "feed stopped", feedErr: nil, expected: nil},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			w, _, err := wal.Open(dir)
			s.Require().NoError(err)
			s.T().Cleanup(func() { _ = w.Close() })

			st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
			s.Require().NoError(err)
			str, err := New(WithStorage(st), WithCache(lru.New[storage.Record](16)))
			s.Require().NoError(err)
			// Running, but with no feed: nothing caches the record Add writes.
			str.started.Store(true)

			addErr := make(chan error, 1)
			go func() {
				_, err := str.Add(context.Background(), []*storage.Record{{DedupKey: 1, Bytes: []byte("v")}})
				addErr <- err
			}()

			s.Require().Eventually(func() bool {
				_, last := st.Range()
				return last == 1
			}, feedTimeout, time.Millisecond, "Add did not write")
			select {
			case <-addErr:
				s.FailNow("Add returned before its record was cached")
			default:
			}

			actualEnd := str.endFeed(tc.feedErr)

			select {
			case actual := <-addErr:
				if tc.expected == nil {
					s.NoError(actualEnd)
					s.NoError(actual)
					return
				}
				s.ErrorIs(actualEnd, tc.expected)
				s.ErrorIs(actualEnd, tc.feedErr)
				s.ErrorIs(actual, tc.expected)
			case <-time.After(feedTimeout):
				s.FailNow("Add did not return")
			}
		})
	}
}

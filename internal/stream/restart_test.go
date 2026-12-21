package stream_test

import (
	"context"
	"sync"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/lru"
	"github.com/barnowlsnest/go-wallib/pkg/wal"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

// idle is a Stream that has not been started, over a fresh WAL holding two
// records.
type idle struct {
	stream  *stream.Stream
	wal     *wal.WAL
	storage *storage.Storage
}

func (s *StreamSuite) newIdle() *idle {
	s.T().Helper()

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
	s.Require().NoError(err)
	_, err = st.Write(context.Background(), s.newRecords(2))
	s.Require().NoError(err)

	str, err := stream.New(stream.WithStorage(st), stream.WithCache(lru.New[storage.Record](16)))
	s.Require().NoError(err)

	return &idle{stream: str, wal: w, storage: st}
}

// run starts str in the background with ctx, waits until it is caching, and
// returns the channel Start's error arrives on. The run is stopped on cleanup.
func (s *StreamSuite) run(ctx context.Context, str *stream.Stream) <-chan error {
	s.T().Helper()

	startErr := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() { startErr <- str.Start(ctx) })
	s.T().Cleanup(func() {
		str.Stop(context.Background())
		wg.Wait()
	})
	s.Require().NoError(str.WaitForStart(context.Background(), startTimeout))

	return startErr
}

// receive waits for Start to return.
func (s *StreamSuite) receive(startErr <-chan error) error {
	s.T().Helper()

	select {
	case err := <-startErr:
		return err
	case <-time.After(startTimeout):
		s.FailNow("Start did not return")
		return nil
	}
}

// A feed that ended without Stop cannot start again: Start and WaitForStart
// return ErrStopped after a cancel and ErrFeedStopped after a failure, instead
// of Start panicking on the closed start channel. After Stop it starts again.
func (s *StreamSuite) TestStartAfterFeedEnds() {
	tests := []struct {
		name     string
		end      func(i *idle, cancel context.CancelFunc) error
		expected []error
	}{
		{
			name: "context canceled",
			end: func(_ *idle, cancel context.CancelFunc) error {
				cancel()
				return nil
			},
			expected: []error{stream.ErrStopped},
		},
		{
			name: "feed failed",
			end: func(i *idle, _ context.CancelFunc) error {
				_, err := i.wal.Append(context.Background(), []byte("no header"))
				return err
			},
			expected: []error{stream.ErrFeedStopped, storage.ErrBadRecordHeader},
		},
		{
			name: "stopped",
			end: func(i *idle, _ context.CancelFunc) error {
				i.stream.Stop(context.Background())
				return nil
			},
			expected: nil,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			i := s.newIdle()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			startErr := s.run(ctx, i.stream)
			s.Require().NoError(tc.end(i, cancel))
			_ = s.receive(startErr)

			if tc.expected == nil {
				s.run(context.Background(), i.stream)
				res, err := i.stream.Add(context.Background(), s.newRecords(1))
				s.Require().NoError(err)
				s.Equal(uint64(3), res.AddedRange.Last())
				return
			}

			s.NotPanics(func() {
				actual := i.stream.Start(context.Background())
				for _, expected := range tc.expected {
					s.ErrorIs(actual, expected)
				}
			})
			actualWait := i.stream.WaitForStart(context.Background(), startTimeout)
			for _, expected := range tc.expected {
				s.ErrorIs(actualWait, expected)
			}
		})
	}
}

// Of several Starts at once exactly one runs; the others return
// ErrAlreadyStarted instead of panicking on the start channel.
func (s *StreamSuite) TestConcurrentStarts() {
	tests := []struct {
		name   string
		starts int
	}{
		{name: "two", starts: 2},
		{name: "eight", starts: 8},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			i := s.newIdle()

			startErr := make(chan error, tc.starts)
			var wg sync.WaitGroup
			for range tc.starts {
				wg.Go(func() { startErr <- i.stream.Start(context.Background()) })
			}

			for range tc.starts - 1 {
				s.Require().ErrorIs(s.receive(startErr), stream.ErrAlreadyStarted)
			}
			s.Require().NoError(i.stream.WaitForStart(context.Background(), startTimeout))

			i.stream.Stop(context.Background())
			s.NoError(s.receive(startErr))
			wg.Wait()
		})
	}
}

// The same Stream starts and stops many times in a row, each Stop coming right
// after WaitForStart. TestStartedFollowsStartSignal proves the ordering that
// makes such a Stop always stop the run.
func (s *StreamSuite) TestStopRightAfterWaitForStart() {
	tests := []struct {
		name string
		runs int
	}{
		{name: "one run", runs: 1},
		{name: "many runs", runs: 200},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			i := s.newIdle()

			for range tc.runs {
				startErr := make(chan error, 1)
				go func() { startErr <- i.stream.Start(context.Background()) }()
				s.Require().NoError(i.stream.WaitForStart(context.Background(), startTimeout))

				s.Require().True(i.stream.IsStarted())
				i.stream.Stop(context.Background())
				s.Require().NoError(s.receive(startErr))
			}
		})
	}
}

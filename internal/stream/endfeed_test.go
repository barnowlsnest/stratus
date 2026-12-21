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
			// Claimed and running, but with no feed: nothing caches the record
			// Add writes.
			_, _, err = str.claim(context.Background())
			s.Require().NoError(err)
			markStarted(str)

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

			actualEnd := str.endFeed(str.run, tc.feedErr)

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

// Stop waits for the running Start to return before the Stream can start
// again. A Start meanwhile gets ErrAlreadyStarted. A Stop that gives up first
// leaves the Stream running, and ended once the feed has ended.
func (s *EndFeedSuite) TestStopWaitsForStart() {
	tests := []struct {
		name string
		// stop runs Stop and drives the feed's end; it returns once Stop has.
		stop     func(str *Stream, r *run)
		expected error
	}{
		{
			name: "Start returns while Stop waits",
			stop: func(str *Stream, r *run) {
				stopped := s.stopAsync(context.Background(), str, 1)
				s.Require().ErrorIs(s.claimErr(str), ErrAlreadyStarted)
				_ = str.endFeed(r, nil)
				s.Require().ErrorIs(s.claimErr(str), ErrAlreadyStarted)
				close(r.done)
				s.wait(stopped)
			},
			expected: nil,
		},
		{
			name: "feed fails while Stop waits",
			stop: func(str *Stream, r *run) {
				stopped := s.stopAsync(context.Background(), str, 1)
				_ = str.endFeed(r, errors.New("disk"))
				close(r.done)
				s.wait(stopped)
			},
			expected: ErrFeedStopped,
		},
		{
			name: "one of two Stops gives up before the feed ends",
			stop: func(str *Stream, r *run) {
				ctx, cancel := context.WithCancel(context.Background())
				gaveUp := s.stopAsync(ctx, str, 1)
				stopped := s.stopAsync(context.Background(), str, 2)
				cancel()
				s.wait(gaveUp)
				_ = str.endFeed(r, nil)
				close(r.done)
				s.wait(stopped)
			},
			expected: nil,
		},
		{
			name: "one of two Stops gives up after the feed ended",
			stop: func(str *Stream, r *run) {
				ctx, cancel := context.WithCancel(context.Background())
				gaveUp := s.stopAsync(ctx, str, 1)
				stopped := s.stopAsync(context.Background(), str, 2)
				_ = str.endFeed(r, nil)
				cancel()
				s.wait(gaveUp)
				s.Require().ErrorIs(s.claimErr(str), ErrAlreadyStarted)
				close(r.done)
				s.wait(stopped)
			},
			expected: nil,
		},
		{
			name: "Stop gives up before the feed ends",
			stop: func(str *Stream, r *run) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				str.Stop(ctx)
				s.Require().ErrorIs(s.claimErr(str), ErrAlreadyStarted)
				_ = str.endFeed(r, nil)
				close(r.done)
			},
			expected: ErrStopped,
		},
		{
			name: "Stop gives up after the feed ended",
			stop: func(str *Stream, r *run) {
				ctx, cancel := context.WithCancel(context.Background())
				stopped := s.stopAsync(ctx, str, 1)
				_ = str.endFeed(r, nil)
				s.Require().ErrorIs(s.claimErr(str), ErrAlreadyStarted)
				cancel()
				s.wait(stopped)
				close(r.done)
			},
			expected: ErrStopped,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.newRunning()

			tc.stop(str, str.run)

			actual := s.claimErr(str)
			if tc.expected == nil {
				s.NoError(actual)
				return
			}
			s.ErrorIs(actual, tc.expected)
		})
	}
}

// newRunning is a Stream that a Start has claimed and that is caching, with no
// loop: the test ends its feed and closes its run's done.
func (s *EndFeedSuite) newRunning() *Stream {
	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
	s.Require().NoError(err)
	str, err := New(WithStorage(st), WithCache(lru.New[storage.Record](16)))
	s.Require().NoError(err)

	_, _, err = str.claim(context.Background())
	s.Require().NoError(err)
	markStarted(str)

	return str
}

// markStarted closes the start channel, as Start does once its feed begins.
func markStarted(str *Stream) {
	str.mu.Lock()
	defer str.mu.Unlock()

	close(str.startedChan)
}

// claimErr is what a new Start would get first: claim's error. A successful
// claim is released again.
func (s *EndFeedSuite) claimErr(str *Stream) error {
	_, r, err := str.claim(context.Background())
	if err == nil {
		str.release(r)
	}

	return err
}

// stopAsync runs Stop in the background and returns once waiting Stops number
// waiting.
func (s *EndFeedSuite) stopAsync(ctx context.Context, str *Stream, waiting int) <-chan struct{} {
	stopped := make(chan struct{})
	go func() {
		str.Stop(ctx)
		close(stopped)
	}()

	s.Require().Eventually(func() bool {
		str.mu.RLock()
		defer str.mu.RUnlock()
		return str.run.stoppers == waiting
	}, feedTimeout, time.Millisecond, "Stop did not start waiting")

	return stopped
}

func (s *EndFeedSuite) wait(ch <-chan struct{}) {
	select {
	case <-ch:
	case <-time.After(feedTimeout):
		s.FailNow("Stop did not return")
	}
}

// A Stop whose ctx ends just as Start returns makes the Stream idle: it reads
// whether Start returned instead of which wait ended first, which select picks
// at random when both are ready. Repeated so a coin-flip choice would fail.
func (s *EndFeedSuite) TestStopWhenCtxEndsAsStartReturns() {
	tests := []struct {
		name  string
		tries int
	}{
		{name: "once", tries: 1},
		{name: "repeated", tries: 50},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			for range tc.tries {
				str := s.newRunning()
				r := str.run
				ctx, cancel := context.WithCancel(context.Background())
				stopped := s.stopAsync(ctx, str, 1)

				_ = str.endFeed(r, nil)
				close(r.done)
				cancel()
				s.wait(stopped)

				s.Require().NoError(s.claimErr(str))
			}
		})
	}
}

// When the feed ends on its own, the run's context is canceled too, so it does
// not stay registered with a parent context that lives on.
func (s *EndFeedSuite) TestEndFeedCancelsRun() {
	tests := []struct {
		name    string
		feedErr error
	}{
		{name: "feed failed", feedErr: errors.New("disk")},
		{name: "feed ended", feedErr: nil},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.newRunning()
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()

			str.release(str.run)
			runCtx, r, err := str.claim(parent)
			s.Require().NoError(err)

			_ = str.endFeed(r, tc.feedErr)

			s.Require().ErrorIs(runCtx.Err(), context.Canceled)
			s.NoError(parent.Err())
		})
	}
}

// The stream counts as started exactly when Start closes the start channel,
// since started is derived from that channel under mu. The test holds mu while
// Start waits to close it: the stream is not started yet, and once mu is
// released, WaitForStart returning means IsStarted is true, so a Stop right
// after it always stops the run.
func (s *EndFeedSuite) TestStartedFollowsStartSignal() {
	tests := []struct {
		name   string
		buffer int
	}{
		{name: "buffer of one", buffer: 1},
		{name: "buffer of 64", buffer: 64},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str, startErr := s.startHeldBeforeSignal(tc.buffer)

			blocked := s.Eventually(func() bool { return blockedOnLock("(*Stream).Start(") }, feedTimeout, time.Millisecond)
			actualStarted := str.startedLocked()
			str.mu.Unlock()
			s.Require().True(blocked, "Start never blocked on mu")
			s.False(actualStarted, "started before the start channel closed")

			s.Require().NoError(str.WaitForStart(context.Background(), feedTimeout))
			s.True(str.IsStarted())
			str.Stop(context.Background())
			select {
			case err := <-startErr:
				s.NoError(err)
			case <-time.After(feedTimeout):
				s.FailNow("Start did not return")
			}
		})
	}
}

// startHeldBeforeSignal starts a Stream over an empty WAL and returns with mu
// held while that Start has claimed its run but not closed the start channel.
// A Start that got past the close first is stopped and the try repeated.
func (s *EndFeedSuite) startHeldBeforeSignal(buffer int) (str *Stream, startErr <-chan error) {
	for range 1000 {
		dir := s.T().TempDir()
		w, _, err := wal.Open(dir)
		s.Require().NoError(err)
		s.T().Cleanup(func() { _ = w.Close() })

		st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
		s.Require().NoError(err)
		str, err = New(WithStorage(st), WithCache(lru.New[storage.Record](16)), WithSubscriberBuffer(buffer))
		s.Require().NoError(err)

		errCh := make(chan error, 1)
		go func() { errCh <- str.Start(context.Background()) }()

		if s.holdBeforeSignal(str) {
			return str, errCh
		}

		// Missed: Start is past the close. Wait until it reports itself started
		// so Stop is not a no-op, and bound the wait for Start to return.
		s.Require().Eventually(str.IsStarted, feedTimeout, time.Millisecond)
		str.Stop(context.Background())
		select {
		case <-errCh:
		case <-time.After(feedTimeout):
			s.FailNow("Start did not return after a missed try")
		}
	}

	s.FailNow("never caught Start before its start signal")

	return nil, nil
}

// holdBeforeSignal spins on mu until Start has claimed its run, and keeps mu
// held if the start channel is still open. It reports whether it holds mu.
func (s *EndFeedSuite) holdBeforeSignal(str *Stream) bool {
	deadline := time.Now().Add(feedTimeout)
	for time.Now().Before(deadline) {
		if !str.mu.TryLock() {
			continue
		}
		if str.state == stateRunning {
			if !isClosed(str.startedChan) {
				return true
			}
			str.mu.Unlock()

			return false
		}
		str.mu.Unlock()
	}

	s.FailNow("Start never claimed its run")

	return false
}

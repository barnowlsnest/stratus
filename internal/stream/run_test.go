package stream

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"time"

	"github.com/barnowlsnest/stratus/internal/storage"
)

// blockedOnLock reports whether a goroutine running fn, such as
// "(*Stream).Stop(", is blocked taking a Stream's mu. Tests hold mu and use it
// to know the goroutine has reached the lock before they change the state it
// will see.
func blockedOnLock(fn string) bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, fn) && strings.Contains(g, "(*RWMutex).Lock(") {
			return true
		}
	}

	return false
}

// A Stop that finishes after its run was replaced only leaves that old run's
// count: the new run's feed, ending on its own, still ends the stream. With a
// count shared across runs, the late Stop's entry made the new run's end wait
// for a Stop that never finished it, leaving the stream stuck running.
func (s *EndFeedSuite) TestLateStopOfOldRun() {
	tests := []struct {
		name     string
		feedErr  error
		expected error
	}{
		{name: "new run's feed ends", feedErr: nil, expected: ErrStopped},
		{name: "new run's feed fails", feedErr: errors.New("disk"), expected: ErrFeedStopped},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.newRunning()
			a := str.run

			late := str.beginStop()
			s.Require().Same(a, late)
			stopped := s.stopAsync(context.Background(), str, 2)
			_ = str.endFeed(a, nil)
			close(a.done)
			s.wait(stopped)

			_, b, err := str.claim(context.Background())
			s.Require().NoError(err)
			markStarted(str)
			_ = str.endFeed(b, tc.feedErr)
			close(b.done)

			str.finishStop(late)

			actual := s.claimErr(str)
			s.ErrorIs(actual, tc.expected)
		})
	}
}

// Stop checks that the stream is started and captures its run in one step. A
// Stop that reaches mu after run A was replaced by run B does nothing while B
// is still loading, as any Stop then would, and stops B once B is caching.
func (s *EndFeedSuite) TestStopChecksAndCapturesInOneStep() {
	tests := []struct {
		name             string
		bCaching         bool
		expectedCanceled bool
	}{
		{name: "run B still loading", bCaching: false, expectedCanceled: false},
		{name: "run B caching", bCaching: true, expectedCanceled: true},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.newRunning()
			a := str.run

			str.mu.Lock()
			stopped := make(chan struct{})
			go func() {
				str.Stop(context.Background())
				close(stopped)
			}()
			if !s.Eventually(func() bool { return blockedOnLock("(*Stream).Stop(") }, feedTimeout, time.Millisecond) {
				str.mu.Unlock()
				s.FailNow("Stop never blocked on mu")
			}

			// Run A ended and was stopped; run B is claimed, as claim does.
			a.cancel()
			close(a.done)
			bCtx, bCancel := context.WithCancel(context.Background())
			defer bCancel()
			b := &run{cancel: bCancel, done: make(chan struct{})}
			str.run = b
			str.state = stateRunning
			str.startedChan = make(chan struct{})
			if tc.bCaching {
				close(str.startedChan)
			}
			str.mu.Unlock()

			if tc.bCaching {
				s.Require().Eventually(func() bool { return bCtx.Err() != nil }, feedTimeout, time.Millisecond)
				close(b.done)
			}
			s.wait(stopped)

			actualCanceled := bCtx.Err() != nil
			s.Equal(tc.expectedCanceled, actualCanceled)
		})
	}
}

// A stream whose feed has ended is not started, even while a Stop still waits
// for its Start and keeps the state running. An Add waiting for its records to
// be cached returns as soon as the feed ends, instead of waiting on a stream
// that will cache nothing more.
func (s *EndFeedSuite) TestAddReturnsWhenFeedEndsDuringStop() {
	tests := []struct {
		name     string
		feedErr  error
		expected error
	}{
		{name: "feed ends", feedErr: nil, expected: nil},
		{name: "feed fails", feedErr: errors.New("disk"), expected: ErrFeedStopped},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.newRunning()
			a := str.run
			stopped := s.stopAsync(context.Background(), str, 1)

			addErr := make(chan error, 1)
			go func() {
				_, err := str.Add(context.Background(), []*storage.Record{{DedupKey: 1, Bytes: []byte("v")}})
				addErr <- err
			}()
			s.Require().Eventually(func() bool {
				_, last := str.storage.Range()
				return last == 1
			}, feedTimeout, time.Millisecond, "Add did not write")

			_ = str.endFeed(a, tc.feedErr)

			select {
			case actual := <-addErr:
				if tc.expected == nil {
					s.NoError(actual)
				} else {
					s.ErrorIs(actual, tc.expected)
				}
			case <-time.After(feedTimeout):
				s.Fail("Add still waiting after the feed ended")
			}

			close(a.done)
			s.wait(stopped)
		})
	}
}

// WaitForStart returns nil only while the stream is started. Once the run's
// feed has ended it returns the run's end error, even while a Stop still waits
// for that Start; a start channel from a run a Stop has since made idle sends
// it back to wait for the next Start.
func (s *EndFeedSuite) TestStartOutcome() {
	tests := []struct {
		name         string
		setup        func(str *Stream, r *run) (fired <-chan struct{})
		expectedDone bool
		expectedErr  error
	}{
		{
			name:         "started",
			setup:        func(str *Stream, _ *run) <-chan struct{} { return str.startedChan },
			expectedDone: true,
			expectedErr:  nil,
		},
		{
			name: "feed ended while a Stop waits",
			setup: func(str *Stream, r *run) <-chan struct{} {
				r.stoppers++
				_ = str.endFeed(r, nil)
				return str.startedChan
			},
			expectedDone: true,
			expectedErr:  ErrStopped,
		},
		{
			name: "feed failed",
			setup: func(str *Stream, r *run) <-chan struct{} {
				_ = str.endFeed(r, errors.New("disk"))
				return str.startedChan
			},
			expectedDone: true,
			expectedErr:  ErrFeedStopped,
		},
		{
			name: "channel of a run a Stop made idle",
			setup: func(str *Stream, r *run) <-chan struct{} {
				fired := str.startedChan
				r.stoppers++
				_ = str.endFeed(r, nil)
				close(r.done)
				str.finishStop(r)
				return fired
			},
			expectedDone: false,
			expectedErr:  nil,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.newRunning()
			fired := tc.setup(str, str.run)

			actualDone, actualErr := str.startOutcome(fired)

			s.Equal(tc.expectedDone, actualDone)
			if tc.expectedErr == nil {
				s.NoError(actualErr)
				return
			}
			s.ErrorIs(actualErr, tc.expectedErr)
		})
	}
}

// While a Stop waits for a Start whose feed has ended, WaitForStart returns
// ErrStopped instead of nil, so a caller does not take a stopping stream for a
// started one.
func (s *EndFeedSuite) TestWaitForStartWhileStopping() {
	tests := []struct {
		name     string
		expected error
	}{
		{name: "feed ended, Stop waiting", expected: ErrStopped},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.newRunning()
			r := str.run
			stopped := s.stopAsync(context.Background(), str, 1)
			_ = str.endFeed(r, nil)

			actual := str.WaitForStart(context.Background(), feedTimeout)

			s.ErrorIs(actual, tc.expected)
			close(r.done)
			s.wait(stopped)
		})
	}
}

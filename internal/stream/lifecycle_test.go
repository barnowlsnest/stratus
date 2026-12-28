package stream

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
)

const lifeTimeout = 5 * time.Second

type LifecycleSuite struct {
	suite.Suite
}

func TestLifecycleSuite(t *testing.T) {
	suite.Run(t, new(LifecycleSuite))
}

// fixture is a new Stream over a fresh WAL holding preload records.
type fixture struct {
	stream  *Stream
	wal     *wal.WAL
	storage *storage.Storage
}

func (s *LifecycleSuite) newFixture(preload, buffer int, walOpts ...wal.Option) *fixture {
	dir := s.T().TempDir()
	w, _, err := wal.Open(dir, walOpts...)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
	s.Require().NoError(err)
	if preload > 0 {
		records := make([]*storage.Record, 0, preload)
		for i := range preload {
			records = append(records, &storage.Record{DedupKey: uint64(i + 1), Bytes: fmt.Appendf(nil, "rec-%d", i)})
		}
		_, err = st.Write(context.Background(), records)
		s.Require().NoError(err)
	}

	str, err := New(WithStorage(st), WithCache(ring.New[storage.Record](16)), WithSubscriberBuffer(buffer))
	s.Require().NoError(err)

	return &fixture{stream: str, wal: w, storage: st}
}

// startAsync runs Start in the background and returns the channel its error
// arrives on. Cleanup stops the stream and waits for Start.
func (s *LifecycleSuite) startAsync(ctx context.Context, str *Stream) <-chan error {
	startErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		startErr <- str.Start(ctx)
		close(done)
	}()
	s.T().Cleanup(func() {
		str.Stop(context.Background())
		<-done
	})

	return startErr
}

func (s *LifecycleSuite) receive(ch <-chan error) error {
	select {
	case err := <-ch:
		return err
	case <-time.After(lifeTimeout):
		s.FailNow("no result in time")
		return nil
	}
}

// running puts str in the state Start leaves it in while following the WAL,
// with no loop behind it: the test ends it by calling end, as Start does.
func (s *LifecycleSuite) running(str *Stream, started bool) context.Context {
	runCtx, err := str.begin(context.Background())
	s.Require().NoError(err)
	if started {
		str.mu.Lock()
		close(str.startedChan)
		str.mu.Unlock()
	}

	return runCtx
}

// endFeed ends a running str the way Start does when its feed ends with
// feedErr.
func endFeed(str *Stream, feedErr error) {
	var err error
	if feedErr != nil {
		str.failed.Store(true)
		err = fmt.Errorf("%w: %w", ErrFeedStopped, feedErr)
	}
	str.end(err)
}

// blockedOnLock reports whether a goroutine running fn, such as
// "(*Stream).Start(", is blocked taking a Stream's mu for writing.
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

// A Stream starts once. However the first Start ended, a later Start and
// WaitForStart return why, and a failed cache load is not retried.
func (s *LifecycleSuite) TestStartOnce() {
	tests := []struct {
		name     string
		preload  int
		end      func(f *fixture, cancel context.CancelFunc)
		expected []error
	}{
		{
			name:     "context canceled",
			preload:  2,
			end:      func(_ *fixture, cancel context.CancelFunc) { cancel() },
			expected: []error{ErrStopped},
		},
		{
			name:     "stopped",
			preload:  2,
			end:      func(f *fixture, _ context.CancelFunc) { f.stream.Stop(context.Background()) },
			expected: []error{ErrStopped},
		},
		{
			name:    "feed failed on a bad record",
			preload: 2,
			end: func(f *fixture, _ context.CancelFunc) {
				_, err := f.wal.Append(context.Background(), []byte("no header"))
				s.Require().NoError(err)
			},
			expected: []error{ErrFeedStopped, storage.ErrBadRecordHeader},
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.newFixture(tc.preload, 1)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			startErr := s.startAsync(ctx, f.stream)
			s.Require().NoError(f.stream.WaitForStart(context.Background(), lifeTimeout))
			tc.end(f, cancel)
			_ = s.receive(startErr)

			actualStart := f.stream.Start(context.Background())
			actualWait := f.stream.WaitForStart(context.Background(), lifeTimeout)

			for _, expected := range tc.expected {
				s.ErrorIs(actualStart, expected)
				s.ErrorIs(actualWait, expected)
			}
			s.False(f.stream.IsStarted())
		})
	}
}

// A Start whose cache load fails ends the stream: it is not retried, and a
// WaitForStart that was already waiting returns the load error at once instead
// of waiting out its timeout.
func (s *LifecycleSuite) TestFailedLoad() {
	tests := []struct {
		name     string
		expected error
	}{
		{name: "bad newest record", expected: storage.ErrBadRecordHeader},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.newFixture(2, 1)
			_, err := f.wal.Append(context.Background(), []byte("no header"))
			s.Require().NoError(err)

			waitErr := make(chan error, 1)
			go func() { waitErr <- f.stream.WaitForStart(context.Background(), time.Hour) }()

			actualStart := f.stream.Start(context.Background())
			actualWait := s.receive(waitErr)
			actualRetry := f.stream.Start(context.Background())

			s.ErrorIs(actualStart, tc.expected)
			s.ErrorIs(actualWait, tc.expected)
			s.ErrorIs(actualRetry, tc.expected)
		})
	}
}

// Of several Starts at once exactly one runs; the others return
// ErrAlreadyStarted.
func (s *LifecycleSuite) TestConcurrentStarts() {
	tests := []struct {
		name   string
		starts int
	}{
		{name: "two", starts: 2},
		{name: "eight", starts: 8},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.newFixture(2, 1)
			results := make(chan error, tc.starts)
			for range tc.starts {
				go func() { results <- f.stream.Start(context.Background()) }()
			}

			for range tc.starts - 1 {
				actual := s.receive(results)
				s.Require().ErrorIs(actual, ErrAlreadyStarted)
			}
			s.Require().NoError(f.stream.WaitForStart(context.Background(), lifeTimeout))

			f.stream.Stop(context.Background())
			actual := s.receive(results)
			s.NoError(actual)
		})
	}
}

// Stop cancels a running Start whether it is still loading the cache or
// already following the WAL, and waits for it to return. Several Stops at once
// all cancel and all wait. A Stop on a new Stream does nothing.
func (s *LifecycleSuite) TestStop() {
	tests := []struct {
		name             string
		started          bool
		stops            int
		expectedCanceled bool
	}{
		{name: "loading the cache", started: false, stops: 1, expectedCanceled: true},
		{name: "following the WAL", started: true, stops: 1, expectedCanceled: true},
		{name: "two Stops at once", started: true, stops: 2, expectedCanceled: true},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.newFixture(0, 1)
			runCtx := s.running(f.stream, tc.started)

			stopped := make(chan error, tc.stops)
			for range tc.stops {
				go func() {
					f.stream.Stop(context.Background())
					stopped <- nil
				}()
			}

			actualCanceled := s.Eventually(func() bool { return runCtx.Err() != nil }, lifeTimeout, time.Millisecond)
			select {
			case <-stopped:
				s.FailNow("Stop returned before Start did")
			default:
			}

			endFeed(f.stream, nil)
			for range tc.stops {
				_ = s.receive(stopped)
			}

			s.Equal(tc.expectedCanceled, actualCanceled)
		})
	}
}

// Stop does nothing on a new Stream, which can still start, and returns when
// its own ctx ends even though Start has not returned; the stream ends once
// Start does.
func (s *LifecycleSuite) TestStopEdges() {
	s.Run("new stream", func() {
		f := s.newFixture(0, 1)
		f.stream.Stop(context.Background())

		s.startAsync(context.Background(), f.stream)
		actual := f.stream.WaitForStart(context.Background(), lifeTimeout)
		s.NoError(actual)
	})

	s.Run("ctx ends first", func() {
		f := s.newFixture(0, 1)
		s.running(f.stream, true)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		f.stream.Stop(ctx)
		actualBefore := f.stream.IsStarted()
		endFeed(f.stream, nil)
		actualAfter := f.stream.Start(context.Background())

		s.True(actualBefore, "Stop changed the state")
		s.ErrorIs(actualAfter, ErrStopped)
	})
}

// WaitForStart returns nil only while the stream is started, and why Start
// ended once it has.
func (s *LifecycleSuite) TestWaitForStart() {
	tests := []struct {
		name     string
		feedErr  error
		ended    bool
		expected error
	}{
		{name: "started", ended: false, expected: nil},
		{name: "feed ended", ended: true, feedErr: nil, expected: ErrStopped},
		{name: "feed failed", ended: true, feedErr: errors.New("disk"), expected: ErrFeedStopped},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.newFixture(0, 1)
			s.running(f.stream, true)
			if tc.ended {
				endFeed(f.stream, tc.feedErr)
			}

			actual := f.stream.WaitForStart(context.Background(), lifeTimeout)

			if tc.expected == nil {
				s.NoError(actual)
				return
			}
			s.ErrorIs(actual, tc.expected)
		})
	}
}

// An Add waiting for its records to be cached returns as soon as the feed
// ends: ErrFeedStopped after a failure, what it wrote after a normal stop.
// Start's context is canceled once it returns.
func (s *LifecycleSuite) TestAddWaitingWhenFeedEnds() {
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
			f := s.newFixture(0, 1)
			runCtx := s.running(f.stream, true)

			addErr := make(chan error, 1)
			go func() {
				_, err := f.stream.Add(context.Background(), []*storage.Record{{DedupKey: 1, Bytes: []byte("v")}})
				addErr <- err
			}()
			s.Require().Eventually(func() bool {
				_, last := f.storage.Range()
				return last == 1
			}, lifeTimeout, time.Millisecond, "Add did not write")

			endFeed(f.stream, tc.feedErr)
			actual := s.receive(addErr)

			if tc.expected == nil {
				s.NoError(actual)
			} else {
				s.ErrorIs(actual, tc.expected)
			}
			s.ErrorIs(runCtx.Err(), context.Canceled)
		})
	}
}

// The stream counts as started exactly when Start closes the start channel,
// which it does under mu. The test holds mu while Start waits to close it: the
// stream is not started yet, and once mu is released, WaitForStart returning
// nil means IsStarted is true, so a Stop right after it always cancels Start.
func (s *LifecycleSuite) TestStartedFollowsStartSignal() {
	tests := []struct {
		name   string
		buffer int
	}{
		{name: "buffer of one", buffer: 1},
		{name: "buffer of 64", buffer: 64},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f, startErr := s.startHeldBeforeSignal(tc.buffer)

			blocked := s.Eventually(func() bool { return blockedOnLock("(*Stream).Start(") }, lifeTimeout, time.Millisecond)
			actualStarted := f.stream.startedLocked()
			f.stream.mu.Unlock()
			s.Require().True(blocked, "Start never blocked on mu")
			s.False(actualStarted, "started before the start channel closed")

			s.Require().NoError(f.stream.WaitForStart(context.Background(), lifeTimeout))
			s.True(f.stream.IsStarted())
			f.stream.Stop(context.Background())
			actual := s.receive(startErr)
			s.NoError(actual)
		})
	}
}

// startHeldBeforeSignal starts a Stream over an empty WAL and returns with mu
// held while Start is running but has not closed the start channel. A Start
// that got past the close first is stopped and the try repeated.
func (s *LifecycleSuite) startHeldBeforeSignal(buffer int) (f *fixture, startErr <-chan error) {
	for range 1000 {
		f = s.newFixture(0, buffer)
		errCh := make(chan error, 1)
		go func() { errCh <- f.stream.Start(context.Background()) }()

		if s.holdBeforeSignal(f.stream) {
			return f, errCh
		}

		f.stream.Stop(context.Background())
		_ = s.receive(errCh)
	}

	s.FailNow("never caught Start before its start signal")

	return nil, nil
}

// holdBeforeSignal spins on mu until Start is running, and keeps mu held if
// the start channel is still open. It reports whether it holds mu.
func (s *LifecycleSuite) holdBeforeSignal(str *Stream) bool {
	deadline := time.Now().Add(lifeTimeout)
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

	s.FailNow("Start never began running")

	return false
}

// Why Start returned is recorded for every later Start: a normal end, or a
// cache load cut short by Stop's cancel, is ErrStopped; any other error is kept
// as it is.
func (s *LifecycleSuite) TestEndReason() {
	loadErr := errors.New("read failed")
	tests := []struct {
		name     string
		startErr error
		expected error
	}{
		{name: "normal end", startErr: nil, expected: ErrStopped},
		{name: "load canceled", startErr: fmt.Errorf("scan: %w", context.Canceled), expected: ErrStopped},
		{name: "load failed", startErr: loadErr, expected: loadErr},
		{name: "feed failed", startErr: fmt.Errorf("%w: %w", ErrFeedStopped, loadErr), expected: ErrFeedStopped},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.newFixture(0, 1)
			s.running(f.stream, false)

			f.stream.end(tc.startErr)
			actual := f.stream.Start(context.Background())

			s.ErrorIs(actual, tc.expected)
		})
	}
}

// A cache reload reads old records while new ones arrive, so it must not
// replace a newer record: a tail would then read that one from the WAL. The
// cache of 16 holds IDs 25..40, and IDs 1..30 map to every one of its slots.
func (s *LifecycleSuite) TestReloadKeepsNewerRecords() {
	f := s.newFixture(40, 1)
	s.startAsync(context.Background(), f.stream)
	s.Require().NoError(f.stream.WaitForStart(context.Background(), lifeTimeout))

	s.Require().NoError(f.stream.fetchAndCacheRecords(context.Background(), 1, 30))

	actual, err := f.stream.cache.GetRange(25, 40, nil)
	s.Require().NoError(err)
	s.Len(actual, 16)
}

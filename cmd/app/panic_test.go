package main

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/recovery"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

// A panic on the WAL writer goroutine, outside any request, shuts the server
// down: the Add that hit it fails with the panic, the cache loop ends with
// ErrFeedStopped wrapping it, and runStream returns that error, which run
// exits with, after making it the cause that starts the shutdown.
func (s *StopSuite) TestRunStreamOnWriterPanic() {
	var panicking atomic.Bool
	clock := func() time.Time {
		if panicking.Load() {
			panic("clock boom")
		}

		return time.Now()
	}

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir),
		storage.WithDeduplicator(dedup.New(time.Minute)), storage.WithClock(clock))
	s.Require().NoError(err)
	str, err := stream.New(stream.WithStorage(st), stream.WithCache(ring.New[storage.Record](16)), stream.WithSubscriberBuffer(4))
	s.Require().NoError(err)

	sysCtx, sysCancel := context.WithCancelCause(context.Background())
	defer sysCancel(nil)

	result := make(chan error, 1)
	go func() { result <- runStream(context.Background(), str.Start, sysCancel) }()
	s.Require().NoError(str.WaitForStart(context.Background(), stopWait))

	panicking.Store(true)
	_, actualAdd := str.Add(context.Background(), []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}})
	s.ErrorIs(actualAdd, recovery.ErrPanic)

	select {
	case actual := <-result:
		s.ErrorIs(actual, stream.ErrFeedStopped)
		s.ErrorIs(actual, recovery.ErrPanic)
	case <-time.After(stopWait):
		s.FailNow("the cache loop did not end")
	}
	s.ErrorIs(context.Cause(sysCtx), recovery.ErrPanic)
}

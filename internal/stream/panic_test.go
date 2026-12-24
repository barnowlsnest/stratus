package stream

import (
	"context"

	"github.com/barnowlsnest/stratus/internal/recovery"
	"github.com/barnowlsnest/stratus/internal/storage"
)

// A panic in the cache-fill loop ends Start with ErrFeedStopped wrapping the
// panic, and fails the stream as a failed feed does: an Add made then, and
// every Add after it, return ErrFeedStopped.
func (s *LifecycleSuite) TestCacheLoopPanic() {
	f := s.newFixture(2, 1)
	f.stream.beforeCache = func([]*storage.Record) { panic("cache boom") }

	startErr := s.startAsync(context.Background(), f.stream)
	s.Require().NoError(f.stream.WaitForStart(context.Background(), lifeTimeout))

	_, actualAdd := f.stream.Add(context.Background(), []*storage.Record{{DedupKey: 10, Bytes: []byte("a")}})
	s.ErrorIs(actualAdd, ErrFeedStopped)

	actualStart := s.receive(startErr)
	s.ErrorIs(actualStart, ErrFeedStopped)
	s.ErrorIs(actualStart, recovery.ErrPanic)

	_, actualNext := f.stream.Add(context.Background(), []*storage.Record{{DedupKey: 11, Bytes: []byte("b")}})
	s.ErrorIs(actualNext, ErrFeedStopped)
}

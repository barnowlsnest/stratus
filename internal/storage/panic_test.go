package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/recovery"
)

// followed is a storage holding one record, its WAL and directory, and a
// subscription from that record's ID.
type followed struct {
	st  *Storage
	sub *Subscription
	wal *wal.WAL
	dir string
}

// newFollowed builds a followed; beforeSend is set before the subscription starts.
func (s *FollowerSuite) newFollowed(beforeSend func(*Record)) followed {
	s.T().Helper()

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := New(context.Background(), WithWAL(w), WithDir(dir), WithDeduplicator(dedup.New(time.Minute)))
	s.Require().NoError(err)
	st.beforeSend = beforeSend
	_, err = st.Write(context.Background(), []*Record{{DedupKey: 1, Bytes: []byte("ok")}})
	s.Require().NoError(err)

	ctx, cancel := context.WithCancel(context.Background())
	s.T().Cleanup(cancel)

	_, last := st.Range()
	sub, err := st.Subscribe(ctx, last, 1)
	s.Require().NoError(err)

	return followed{st: st, sub: sub, wal: w, dir: dir}
}

// A panic in the dedup hook, on the WAL writer goroutine, writes none of the
// batch and fails the storage: the write that hit it returns the panic, the
// subscription ends with it, and later writes are refused. After a restart the
// keys come from the WAL, so the lost batch can be written again.
func (s *FollowerSuite) TestPreparePanicFailsStorage() {
	f := s.newFollowed(nil)
	st, sub := f.st, f.sub
	_, lastBefore := st.Range()

	// Set before the write reaches the WAL writer goroutine, which then reads it.
	st.clock.now = func() time.Time { panic("clock boom") }
	_, actualWrite := st.Write(context.Background(), []*Record{{DedupKey: 2, Bytes: []byte("lost")}})
	s.Require().ErrorIs(actualWrite, recovery.ErrPanic)

	_, lastAfter := st.Range()
	s.Equal(lastBefore, lastAfter, "no record of the batch is written")

	s.drain(sub)
	s.Require().ErrorIs(sub.Err(), recovery.ErrPanic)

	// With a working clock, the write would pass if the storage had not failed.
	st.clock.now = time.Now
	_, actualRetry := st.Write(context.Background(), []*Record{{DedupKey: 3, Bytes: []byte("refused")}})
	s.ErrorIs(actualRetry, recovery.ErrPanic)

	s.Require().NoError(f.wal.Close())
	reopened, _, err := wal.Open(f.dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = reopened.Close() })
	restarted, err := New(context.Background(), WithWAL(reopened), WithDir(f.dir), WithDeduplicator(dedup.New(time.Minute)))
	s.Require().NoError(err)

	actualRestart, err := restarted.Write(context.Background(), []*Record{{DedupKey: 2, Bytes: []byte("again")}})
	s.Require().NoError(err)
	s.Equal(uint64(1), actualRestart.WrittenCount, "the lost batch's key is not a duplicate")
	s.Zero(actualRestart.DuplicatesCount)
}

// Once the storage has failed, Prepare writes nothing and remembers no key,
// so a batch already waiting behind the one that panicked is not written
// against half-updated keys; the write returns the failure.
func (s *FollowerSuite) TestPrepareAfterFailure() {
	cause := fmt.Errorf("storage: %w", recovery.ErrPanic)
	failed, fail := context.WithCancelCause(context.Background())
	fail(cause)

	dup := dedup.New(time.Minute)
	hook := &dedupHook{
		dup:      dup,
		clock:    &writeClock{now: time.Now},
		keys:     []uint64{5, 6},
		payloads: [][]byte{encodeRecord(5, []byte("a")), encodeRecord(6, []byte("b"))},
		failed:   failed,
		fail:     fail,
	}

	actualKeep := hook.Prepare()
	s.Equal([]bool{false, false}, actualKeep)
	s.ErrorIs(hook.err, recovery.ErrPanic)
	s.NoError(dup.Try(5), "no key is remembered")
	s.NoError(dup.Try(6), "no key is remembered")
}

// A panic in the subscription goroutine ends the feed: Records is closed and
// Err reports the panic.
func (s *FollowerSuite) TestSubscriptionPanic() {
	f := s.newFollowed(func(*Record) { panic("send boom") })

	s.drain(f.sub)
	s.ErrorIs(f.sub.Err(), recovery.ErrPanic)
}

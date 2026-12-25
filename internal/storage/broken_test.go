package storage

import (
	"context"
	"os"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"

	"github.com/barnowlsnest/stratus/internal/dedup"
)

// writeBreakingWAL writes records to st with the WAL directory write-only, so
// the WAL breaks if the append rolls to a new segment: the new segment's file
// is made, but the directory cannot be opened to fsync it, nor to fsync its
// removal, so the WAL cannot tell whether the file is gone. It returns the
// write's error.
func (s *FollowerSuite) writeBreakingWAL(st *Storage, dir string, records []*Record) error {
	s.T().Helper()

	if os.Geteuid() == 0 {
		s.T().Skip("root ignores directory permissions")
	}

	s.Require().NoError(os.Chmod(dir, 0o300))                    //nolint:gosec // a test directory, made write-only on purpose
	defer func() { s.Require().NoError(os.Chmod(dir, 0o700)) }() //nolint:gosec // restores the test directory

	_, err := st.Write(context.Background(), records)

	return err
}

// A broken WAL fails the storage: the write that broke it returns wal.ErrBroken,
// the subscription ends with it, and later writes and deletes are refused with
// it. After a restart the lost batch's key is not a duplicate, so it can be
// written again.
func (s *FollowerSuite) TestBrokenWALFailsStorage() {
	dir := s.T().TempDir()
	// Every segment holds one record, so the second append rolls.
	w, _, err := wal.Open(dir, wal.WithMaxSegmentSize(1))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := New(context.Background(), WithWAL(w), WithDir(dir), WithDeduplicator(dedup.New(time.Minute)))
	s.Require().NoError(err)
	_, err = st.Write(context.Background(), []*Record{{DedupKey: 1, Bytes: []byte("ok")}})
	s.Require().NoError(err)

	ctx, cancel := context.WithCancel(context.Background())
	s.T().Cleanup(cancel)
	_, last := st.Range()
	sub, err := st.Subscribe(ctx, last, 1)
	s.Require().NoError(err)

	actualWrite := s.writeBreakingWAL(st, dir, []*Record{{DedupKey: 2, Bytes: []byte("lost")}})
	s.Require().ErrorIs(actualWrite, wal.ErrBroken)

	s.drain(sub)
	s.Require().ErrorIs(sub.Err(), wal.ErrBroken)

	_, actualRetry := st.Write(context.Background(), []*Record{{DedupKey: 3, Bytes: []byte("refused")}})
	s.ErrorIs(actualRetry, wal.ErrBroken)
	s.ErrorIs(st.Del(context.Background(), last), wal.ErrBroken)

	s.Require().NoError(w.Close())
	reopened, _, err := wal.Open(dir, wal.WithMaxSegmentSize(1))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = reopened.Close() })
	restarted, err := New(context.Background(), WithWAL(reopened), WithDir(dir), WithDeduplicator(dedup.New(time.Minute)))
	s.Require().NoError(err)

	actualRestart, err := restarted.Write(context.Background(), []*Record{{DedupKey: 2, Bytes: []byte("again")}})
	s.Require().NoError(err)
	s.Equal(uint64(1), actualRestart.WrittenCount, "the lost batch's key is not a duplicate")
	s.Zero(actualRestart.DuplicatesCount)
}

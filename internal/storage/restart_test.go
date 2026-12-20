package storage_test

import (
	"context"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
)

// openAt opens the WAL in dir and a storage on it with the given dedup window.
// The WAL is closed when the test ends, or earlier through the returned close.
func (s *StorageSuite) openAt(dir string, window time.Duration) (st *storage.Storage, closeWAL func(), err error) {
	s.T().Helper()

	return s.openAtCtx(context.Background(), dir, window)
}

// openAtCtx is openAt with the context storage.New reloads dedup keys under.
func (s *StorageSuite) openAtCtx(
	ctx context.Context, dir string, window time.Duration,
) (st *storage.Storage, closeWAL func(), err error) {
	s.T().Helper()

	w, _, err := wal.Open(dir)
	s.Require().NoError(err)

	closed := false
	closeWAL = func() {
		if !closed {
			closed = true
			_ = w.Close()
		}
	}
	s.T().Cleanup(closeWAL)

	st, err = storage.New(ctx, storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(window)))

	return st, closeWAL, err
}

// readAll returns the payloads of every record in st, in ID order.
func (s *StorageSuite) readAll(st *storage.Storage) []string {
	s.T().Helper()

	first, last := st.Range()
	var actual []string
	err := st.ReadEach(context.Background(), first, last, func(r *storage.Record) error {
		actual = append(actual, string(r.Bytes))
		return nil
	})
	s.Require().NoError(err)

	return actual
}

// A retry after a restart is a duplicate while its key is inside the dedup
// window and is written once the window has passed.
func (s *StorageSuite) TestWriteRetryAfterRestart() {
	tests := []struct {
		name               string
		window             time.Duration
		wait               time.Duration
		expectedWritten    uint64
		expectedDuplicates uint64
	}{
		{name: "inside window", window: time.Minute, expectedWritten: 0, expectedDuplicates: 1},
		{name: "outside window", window: 100 * time.Millisecond, wait: 150 * time.Millisecond, expectedWritten: 1},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()

			st, closeWAL, err := s.openAt(dir, tc.window)
			s.Require().NoError(err)
			_, err = st.Write(context.Background(), []*storage.Record{
				{DedupKey: 1, Bytes: []byte("a")},
				{DedupKey: 2, Bytes: []byte("b")},
			})
			s.Require().NoError(err)
			closeWAL()

			<-time.After(tc.wait)

			st, _, err = s.openAt(dir, tc.window)
			s.Require().NoError(err)
			actual, err := st.Write(context.Background(), []*storage.Record{{DedupKey: 2, Bytes: []byte("b")}})
			s.Require().NoError(err)
			s.Equal(tc.expectedWritten, actual.WrittenCount)
			s.Equal(tc.expectedDuplicates, actual.DuplicatesCount)
		})
	}
}

// A WAL directory written before records had a header still opens: its records
// read back unchanged, and records written after them read back too, also after
// another restart.
func (s *StorageSuite) TestOpenLegacyDir() {
	dir := s.T().TempDir()

	w, _, err := wal.Open(dir)
	s.Require().NoError(err)
	for _, payload := range []string{"old-1", "old-2"} {
		_, err = w.Append(context.Background(), []byte(payload))
		s.Require().NoError(err)
	}
	s.Require().NoError(w.Close())

	st, closeWAL, err := s.openAt(dir, time.Minute)
	s.Require().NoError(err)
	_, err = st.Write(context.Background(), []*storage.Record{{DedupKey: 1, Bytes: []byte("new-3")}})
	s.Require().NoError(err)
	closeWAL()

	st, _, err = s.openAt(dir, time.Minute)
	s.Require().NoError(err)

	expected := []string{"old-1", "old-2", "new-3"}
	s.Equal(expected, s.readAll(st))

	actual, err := st.Write(context.Background(), []*storage.Record{{DedupKey: 1, Bytes: []byte("new-3")}})
	s.Require().NoError(err)
	s.Equal(uint64(1), actual.DuplicatesCount)
}

// A record after the legacy boundary whose header can't be decoded fails the
// read and, as the newest record, the next start, with dedup on or off: start
// reads the newest record's write time either way.
func (s *StorageSuite) TestBadRecordHeader() {
	tests := []struct {
		name   string
		reopen bool
		action func(dir string, st *storage.Storage) error
	}{
		{
			name: "read",
			action: func(_ string, st *storage.Storage) error {
				return st.ReadEach(context.Background(), 1, 1, func(*storage.Record) error { return nil })
			},
		},
		{
			name:   "start with dedup on",
			reopen: true,
			action: func(dir string, _ *storage.Storage) error {
				_, _, err := s.openAt(dir, time.Minute)
				return err
			},
		},
		{
			name:   "start with dedup off",
			reopen: true,
			action: func(dir string, _ *storage.Storage) error {
				_, _, err := s.openAt(dir, 0)
				return err
			},
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()

			w, _, err := wal.Open(dir)
			s.Require().NoError(err)

			// Open storage first, so the bad record is the only one and comes
			// after the legacy boundary.
			st, err := storage.New(context.Background(),
				storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
			s.Require().NoError(err)
			_, err = w.Append(context.Background(), []byte("no header"))
			s.Require().NoError(err)

			if tc.reopen {
				s.Require().NoError(w.Close())
			} else {
				s.T().Cleanup(func() { _ = w.Close() })
			}

			actual := tc.action(dir, st)
			s.Require().ErrorIs(actual, storage.ErrBadRecordHeader)
		})
	}
}

// storage.New stops reading the WAL once its context is done, so a shutdown
// signal during a long dedup key reload is not held up by it. It reads the
// newest record's write time even with dedup off; an empty WAL has nothing to
// read and the context is not consulted.
func (s *StorageSuite) TestNewStopsOnDoneContext() {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()

	tests := []struct {
		ctx         context.Context
		expectedErr error
		name        string
		window      time.Duration
		empty       bool
	}{
		{name: "canceled", ctx: canceled, window: time.Minute, expectedErr: context.Canceled},
		{name: "deadline passed", ctx: expired, window: time.Minute, expectedErr: context.DeadlineExceeded},
		{name: "dedup off", ctx: canceled, window: 0, expectedErr: context.Canceled},
		{name: "empty WAL", ctx: canceled, window: time.Minute, empty: true, expectedErr: nil},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()

			st, closeWAL, err := s.openAt(dir, time.Minute)
			s.Require().NoError(err)
			if !tc.empty {
				_, err = st.Write(context.Background(), s.newRecordsWithKeys(1, 2, 3))
				s.Require().NoError(err)
			}
			closeWAL()

			_, _, actual := s.openAtCtx(tc.ctx, dir, tc.window)
			if tc.expectedErr == nil {
				s.Require().NoError(actual)

				return
			}

			s.Require().ErrorIs(actual, tc.expectedErr)
		})
	}
}

// newRecordsWithKeys builds one record per key.
func (s *StorageSuite) newRecordsWithKeys(keys ...uint64) []*storage.Record {
	records := make([]*storage.Record, 0, len(keys))
	for _, key := range keys {
		records = append(records, &storage.Record{DedupKey: key, Bytes: []byte("x")})
	}

	return records
}

package main

import (
	"context"
	"os"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

// oneRecordAdd is an AddRequest of one record.
func oneRecordAdd(key uint64) *stratusv1.AddRequest {
	return &stratusv1.AddRequest{Records: []*stratusv1.InputRecord{{DedupKey: key, RawData: []byte("a")}}}
}

// A broken WAL shuts the server down: the Add that broke it fails with
// UNAVAILABLE, the cache loop ends with ErrFeedStopped wrapping wal.ErrBroken,
// and runStream returns that error, which run exits with, after making it the
// cause that starts the shutdown. Until the server stops, an Add gets
// UNAVAILABLE without writing and a Delete gets UNAVAILABLE from the WAL.
func (s *StopSuite) TestRunStreamOnBrokenWAL() {
	if os.Geteuid() == 0 {
		s.T().Skip("root ignores directory permissions")
	}

	dir := s.T().TempDir()
	// Every segment holds one record, so the second append rolls.
	w, _, err := wal.Open(dir, wal.WithMaxSegmentSize(1))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = w.Close() })

	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir),
		storage.WithDeduplicator(dedup.New(time.Minute)))
	s.Require().NoError(err)
	str, err := stream.New(stream.WithStorage(st), stream.WithCache(ring.New[storage.Record](16)), stream.WithSubscriberBuffer(4))
	s.Require().NoError(err)
	_, _, client := s.serve(str)

	sysCtx, sysCancel := context.WithCancelCause(context.Background())
	defer sysCancel(nil)

	result := make(chan error, 1)
	go func() { result <- runStream(context.Background(), str.Start, sysCancel) }()
	s.Require().NoError(str.WaitForStart(context.Background(), stopWait))

	_, err = client.Add(context.Background(), oneRecordAdd(1))
	s.Require().NoError(err)

	// With the directory write-only, the roll's new segment file is made but
	// the directory cannot be opened to fsync it, nor its removal, so the WAL
	// cannot tell whether the file is gone and breaks.
	s.Require().NoError(os.Chmod(dir, 0o300)) //nolint:gosec // a test directory, made write-only on purpose
	_, actualAdd := client.Add(context.Background(), oneRecordAdd(2))
	s.Require().NoError(os.Chmod(dir, 0o700)) //nolint:gosec // restores the test directory
	s.Equal(codes.Unavailable, status.Code(actualAdd), actualAdd)

	select {
	case actual := <-result:
		s.ErrorIs(actual, stream.ErrFeedStopped)
		s.ErrorIs(actual, wal.ErrBroken)
	case <-time.After(stopWait):
		s.FailNow("the cache loop did not end")
	}
	s.ErrorIs(context.Cause(sysCtx), wal.ErrBroken)

	_, actualRetry := client.Add(context.Background(), oneRecordAdd(3))
	s.Equal(codes.Unavailable, status.Code(actualRetry), actualRetry)
	_, actualDelete := client.Delete(context.Background(), &stratusv1.DeleteRequest{EndId: 1})
	s.Equal(codes.Unavailable, status.Code(actualDelete), actualDelete)
}

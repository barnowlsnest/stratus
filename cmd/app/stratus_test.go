package main

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/app/config"
	"github.com/barnowlsnest/stratus/cmd/app/server"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
	"github.com/barnowlsnest/stratus/internal/topics"
)

const (
	// stopWait bounds how long a test waits for an RPC to start or end.
	stopWait = 5 * time.Second
	// tailTimeout is far longer than any test runs, as a real tail's timeout can be.
	tailTimeout = time.Hour
	// addExit is how long a canceled Add takes to return.
	addExit = 100 * time.Millisecond
)

// stopStream is a server.Stream with nothing to read. It reports when a tail
// starts watching, when an Add starts and when it returns. Its Add returns
// after addDelay, or, when addDelay is negative, addExit after its context is
// canceled, like a WAL write the writer had already accepted.
type stopStream struct {
	server.Stream
	watching chan struct{}
	adding   chan struct{}
	added    chan struct{}
	addDelay time.Duration
}

func newStopStream(addDelay time.Duration) *stopStream {
	return &stopStream{
		watching: make(chan struct{}, 1),
		adding:   make(chan struct{}, 1),
		added:    make(chan struct{}),
		addDelay: addDelay,
	}
}

func (f *stopStream) GetBatch(_ context.Context, _, _ uint64, dst []*storage.Record) ([]*storage.Record, error) {
	return dst, nil
}

func (f *stopStream) FirstID() uint64 { return 1 }

func (f *stopStream) MaxBatchRecords() uint64 { return 1 }

func (f *stopStream) Watch() (wake <-chan struct{}, stop func()) {
	f.watching <- struct{}{}

	return make(chan struct{}), func() {}
}

func (f *stopStream) Add(ctx context.Context, _ []*storage.Record) (stream.AddResult, error) {
	f.adding <- struct{}{}
	defer close(f.added)

	if f.addDelay < 0 {
		<-ctx.Done()
		time.Sleep(addExit)
		return stream.AddResult{}, ctx.Err()
	}

	select {
	case <-time.After(f.addDelay):
		return stream.AddResult{}, nil
	case <-ctx.Done():
		return stream.AddResult{}, ctx.Err()
	}
}

type StopSuite struct {
	suite.Suite
}

func TestStopSuite(t *testing.T) {
	suite.Run(t, new(StopSuite))
}

// serve starts a gRPC server for str over bufconn and returns it with a client.
func (s *StopSuite) serve(str server.Stream) (grpcServer *grpc.Server, apiServer *server.Server, client stratusv1.StreamServiceClient) {
	s.T().Helper()

	return s.serveTopics(oneTopic{str})
}

// serveTopics is serve for a set of topics.
func (s *StopSuite) serveTopics(
	all server.Topics,
) (grpcServer *grpc.Server, apiServer *server.Server, client stratusv1.StreamServiceClient) {
	s.T().Helper()

	lis := bufconn.Listen(1 << 20)
	grpcServer = grpc.NewServer()
	apiServer = server.New(all)
	stratusv1.RegisterStreamServiceServer(grpcServer, apiServer)

	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = grpcServer.Serve(lis)
	}()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)

	s.T().Cleanup(func() {
		_ = conn.Close()
		grpcServer.Stop()
		<-served
	})

	return grpcServer, apiServer, stratusv1.NewStreamServiceClient(conn)
}

// waitFor fails the test unless ch receives within stopWait.
func (s *StopSuite) waitFor(ch <-chan struct{}, what string) {
	s.T().Helper()

	select {
	case <-ch:
	case <-time.After(stopWait):
		s.FailNow(what + " did not start")
	}
}

// receiveErr returns the error that ends the tail, or fails after stopWait.
func (s *StopSuite) receiveErr(tail grpc.ServerStreamingClient[stratusv1.ReadResponse]) error {
	s.T().Helper()

	done := make(chan error, 1)
	go func() {
		for {
			if _, err := tail.Recv(); err != nil {
				done <- err
				return
			}
		}
	}()

	select {
	case err := <-done:
		return err
	case <-time.After(stopWait):
		s.FailNow("tail did not end")
		return nil
	}
}

// An open tail with a long timeout no longer holds shutdown up: it ends with
// UNAVAILABLE and the stop is graceful, well before the limit. GracefulStop
// used to wait for it until its own timeout, up to 24h.
func (s *StopSuite) TestStopEndsTails() {
	str := newStopStream(0)
	grpcServer, apiServer, client := s.serve(str)

	tail, err := client.ReadOffset(context.Background(), &stratusv1.ReadOffsetRequest{
		StartId: 1, MaxRecords: 1 << 40, Timeout: durationpb.New(tailTimeout),
	})
	s.Require().NoError(err)
	s.waitFor(str.watching, "tail")

	started := time.Now()
	forced := stopGRPC(stopArgs{grpc: grpcServer, api: apiServer, timeout: stopWait})
	elapsed := time.Since(started)

	s.False(forced)
	s.Less(elapsed, stopWait)
	s.Equal(codes.Unavailable, status.Code(s.receiveErr(tail)))
}

// groupTopic is oneTopic with consumer groups.
type groupTopic struct {
	oneTopic
	groups *groups.Groups
}

func (t groupTopic) Groups(string) (*groups.Groups, error) { return t.groups, nil }

// An open ReadGroup stream, which has no timeout, ends with UNAVAILABLE too and
// does not hold shutdown up.
func (s *StopSuite) TestStopEndsReadGroup() {
	str := newStopStream(0)
	all, err := groups.New(groups.WithDir(s.T().TempDir()), groups.WithMaxGroups(1), groups.WithMaxUnacked(1),
		groups.WithRange(func() (first, last uint64) { return 0, 0 }))
	s.Require().NoError(err)
	grpcServer, apiServer, client := s.serveTopics(groupTopic{oneTopic{str}, all})

	records, err := client.ReadGroup(context.Background(), &stratusv1.ReadGroupRequest{
		Group: "workers", MaxUnacked: 1, AckTimeout: durationpb.New(tailTimeout),
	})
	s.Require().NoError(err)
	s.waitFor(str.watching, "ReadGroup")

	s.False(stopGRPC(stopArgs{grpc: grpcServer, api: apiServer, timeout: stopWait}))
	s.Equal(codes.Unavailable, status.Code(s.receiveErr(records)))
	s.Zero(all.List()[0].Members)
}

// A unary RPC in progress when shutdown starts finishes normally if it does so
// within the limit, and is canceled by a forced stop at the limit otherwise.
// Either way its handler has returned when the stop does, so the stream and
// WAL never close under it.
func (s *StopSuite) TestStopUnaryInProgress() {
	const limit = 300 * time.Millisecond

	tests := []struct {
		name           string
		addDelay       time.Duration
		expectedForced bool
		expectedCode   codes.Code
	}{
		{name: "finishes within the limit", addDelay: 50 * time.Millisecond, expectedCode: codes.OK},
		{name: "outlasts the limit", addDelay: -1, expectedForced: true, expectedCode: codes.Unavailable},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := newStopStream(tc.addDelay)
			grpcServer, apiServer, client := s.serve(str)

			addErr := make(chan error, 1)
			go func() {
				_, err := client.Add(context.Background(), &stratusv1.AddRequest{
					Records: []*stratusv1.InputRecord{{DedupKey: 1, RawData: []byte("v")}},
				})
				addErr <- err
			}()
			s.waitFor(str.adding, "add")

			started := time.Now()
			actualForced := stopGRPC(stopArgs{grpc: grpcServer, api: apiServer, timeout: limit})
			elapsed := time.Since(started)

			s.Equal(tc.expectedForced, actualForced)
			select {
			case <-str.added:
			default:
				s.Fail("stop returned before the Add handler did")
			}
			if tc.expectedForced {
				s.GreaterOrEqual(elapsed, limit)
			}
			s.Less(elapsed, stopWait)

			select {
			case err := <-addErr:
				s.Equal(tc.expectedCode, status.Code(err))
			case <-time.After(stopWait):
				s.Fail("add did not end")
			}
		})
	}
}

// The cache loop stops only after gRPC has stopped, so an Add in progress
// finishes first: it waits for the loop to cache its records. The loop used to
// stop at the signal, leaving such an Add waiting until its own deadline.
func (s *StopSuite) TestStopServingStopsCacheLast() {
	str := newStopStream(50 * time.Millisecond)
	grpcServer, apiServer, client := s.serve(str)

	addErr := make(chan error, 1)
	go func() {
		_, err := client.Add(context.Background(), &stratusv1.AddRequest{
			Records: []*stratusv1.InputRecord{{DedupKey: 1, RawData: []byte("v")}},
		})
		addErr <- err
	}()
	s.waitFor(str.adding, "add")

	addDoneAtCacheStop := false
	forced := stopServing(stopArgs{grpc: grpcServer, api: apiServer, timeout: stopWait, stopCache: func() {
		select {
		case <-str.added:
			addDoneAtCacheStop = true
		default:
		}
	}})

	s.False(forced)
	s.True(addDoneAtCacheStop)
	s.NoError(<-addErr)
}

// A signal is a normal stop: shutdown stops serving and the cache loop and
// returns nil. It used to return the signal context's error, which run logged
// as "app error: context canceled" on every shutdown.
func (s *StopSuite) TestShutdownReturnsNil() {
	str := newStopStream(0)
	grpcServer, apiServer, _ := s.serve(str)
	quiet := logger.New(logger.Config{Level: logger.ErrorLevel, Format: logger.TextFormat})

	cacheStopped := false
	actual := shutdown(context.Canceled, stopArgs{
		log: quiet, grpc: grpcServer, api: apiServer, timeout: stopWait, stopCache: func() { cacheStopped = true },
	})

	s.NoError(actual)
	s.True(cacheStopped)
}

// floodStream always has another large record to read, so a tail whose client
// does not read fills the flow-control window and blocks in Send. reads counts
// its reads.
type floodStream struct {
	server.Stream
	reads atomic.Int64
}

func (f *floodStream) GetBatch(_ context.Context, fromID, _ uint64, dst []*storage.Record) ([]*storage.Record, error) {
	f.reads.Add(1)

	return append(dst, &storage.Record{ID: fromID, Bytes: make([]byte, 16<<10)}), nil
}

func (f *floodStream) FirstID() uint64 { return 1 }

func (f *floodStream) Watch() (wake <-chan struct{}, stop func()) {
	return make(chan struct{}), func() {}
}

// waitStalled returns once f has not been read for stallWait, which means its
// tail is blocked in Send, or fails after stopWait.
func (s *StopSuite) waitStalled(f *floodStream) {
	s.T().Helper()

	const stallWait = 200 * time.Millisecond

	deadline := time.Now().Add(stopWait)
	last := f.reads.Load()
	for time.Now().Before(deadline) {
		time.Sleep(stallWait)
		current := f.reads.Load()
		if current > 0 && current == last {
			return
		}
		last = current
	}
	s.FailNow("tail never blocked in Send")
}

// A tail blocked in Send, because its client stopped reading, cannot see the
// shutdown signal: gRPC unblocks Send only when the stream ends. The forced
// stop at the limit ends it, so shutdown is still bounded.
func (s *StopSuite) TestStopEndsTailBlockedInSend() {
	const limit = 300 * time.Millisecond

	str := &floodStream{}
	grpcServer, apiServer, client := s.serve(str)

	// The client never calls Recv, so the window fills.
	_, err := client.ReadOffset(context.Background(), &stratusv1.ReadOffsetRequest{
		StartId: 1, MaxRecords: 1 << 40, Timeout: durationpb.New(tailTimeout),
	})
	s.Require().NoError(err)
	s.waitStalled(str)

	started := time.Now()
	actual := stopGRPC(stopArgs{grpc: grpcServer, api: apiServer, timeout: limit})
	elapsed := time.Since(started)

	s.True(actual)
	s.GreaterOrEqual(elapsed, limit)
	s.Less(elapsed, stopWait)
}

// A cache loop that fails shuts the server down with its error as the cause,
// and run returns that error; one that stops normally cancels nothing. A cache
// load cut short by a stop returns context.Canceled, which is a normal stop.
func (s *StopSuite) TestRunStreamCancelsOnFailure() {
	failure := errors.New("feed failed")
	tests := []struct {
		name     string
		startErr error
		stopped  bool
		expected error
	}{
		{name: "feed failed", startErr: failure, expected: failure},
		{name: "stopped", startErr: nil},
		{name: "cache load cut short by a stop", startErr: context.Canceled, stopped: true},
		{name: "canceled error without a stop", startErr: context.Canceled, expected: context.Canceled},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)

			streamCtx, streamCancel := context.WithCancel(context.Background())
			defer streamCancel()
			if tc.stopped {
				streamCancel()
			}

			actual := runStream(streamCtx, func(context.Context) error { return tc.startErr }, cancel)

			if tc.expected == nil {
				s.NoError(actual)
				s.NoError(ctx.Err())
				return
			}
			s.ErrorIs(actual, tc.expected)
			s.ErrorIs(context.Cause(ctx), tc.expected)
		})
	}
}

// waitStub is a startWaiter. When ready, WaitForStart returns nil at once;
// otherwise it waits like the real one until load has passed (never, when it
// is zero), ctx ends or timeout passes.
type waitStub struct {
	ready bool
	load  time.Duration
}

func (w waitStub) WaitForStart(ctx context.Context, timeout time.Duration) error {
	if w.ready {
		return nil
	}

	tCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var loaded <-chan time.Time
	if w.load > 0 {
		loaded = time.After(w.load)
	}

	select {
	case <-loaded:
		return nil
	case <-tCtx.Done():
		return tCtx.Err()
	}
}

type StartSuite struct {
	suite.Suite
}

func TestStartSuite(t *testing.T) {
	suite.Run(t, new(StartSuite))
}

// TestWaitForStream tells apart a signal (a normal stop, nil), a failed Start
// (its error) and the start timeout (an error).
func (s *StartSuite) TestWaitForStream() {
	errStart := errors.New("start failed")
	errSignal := errors.New("terminated signal received")

	testCases := []struct {
		name          string
		ready         bool
		signal        bool
		startErr      error
		expectedReady bool
		expectedErr   error
	}{
		{name: "ready", ready: true, expectedReady: true},
		{name: "signal", signal: true},
		{name: "start failed", startErr: errStart, expectedErr: errStart},
		{name: "timeout", expectedErr: context.DeadlineExceeded},
		{name: "start failed, then signal", startErr: errStart, signal: true, expectedErr: errStart},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			sigCtx, sigCancel := context.WithCancelCause(context.Background())
			defer sigCancel(nil)

			sysCtx, sysCancel := context.WithCancelCause(sigCtx)
			defer sysCancel(nil)

			if tc.startErr != nil {
				sysCancel(tc.startErr)
			}

			if tc.signal {
				sigCancel(errSignal)
			}

			actualReady, actualErr := waitForStream(sigCtx, sysCtx, waitStub{ready: tc.ready},
				&config.Config{StartTimeout: 50 * time.Millisecond})

			s.Equal(tc.expectedReady, actualReady)
			if tc.expectedErr == nil {
				s.NoError(actualErr)
			} else {
				s.ErrorIs(actualErr, tc.expectedErr)
			}
		})
	}
}

// start_timeout is the limit on a cache load: one longer than the default 30s
// starts under a higher limit, and one past the limit fails when it is reached.
func (s *StartSuite) TestStartTimeout() {
	const limit = time.Minute

	testCases := []struct {
		name          string
		load          time.Duration
		expectedReady bool
		expectedErr   error
		expectedWait  time.Duration
	}{
		{name: "load outlasts the default", load: 31 * time.Second, expectedReady: true, expectedWait: 31 * time.Second},
		{name: "load outlasts the limit", load: 2 * limit, expectedErr: context.DeadlineExceeded, expectedWait: limit},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(*testing.T) {
				ctx := context.Background()
				began := time.Now()

				actualReady, actualErr := waitForStream(ctx, ctx, waitStub{load: tc.load}, &config.Config{StartTimeout: limit})

				s.Equal(tc.expectedReady, actualReady)
				s.ErrorIs(actualErr, tc.expectedErr)
				s.Equal(tc.expectedWait, time.Since(began))
			})
		})
	}
}

// oneTopic is a Topics where every topic is str.
type oneTopic struct {
	str server.Stream
}

func (t oneTopic) Get(string) (server.Stream, error) { return t.str, nil }

func (t oneTopic) GetOrCreate(context.Context, string, []*storage.Record) (server.Stream, error) {
	return t.str, nil
}

func (oneTopic) Groups(string) (*groups.Groups, error) { return nil, topics.ErrNotFound }

func (oneTopic) Names() []string { return nil }

func (oneTopic) StopCreating() {}

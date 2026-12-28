package main

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/app/config"
	"github.com/barnowlsnest/stratus/cmd/app/server"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
	"github.com/barnowlsnest/stratus/internal/topics"
	stratusclient "github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const ordersTopic = "orders"

// ordersDir is ordersTopic's directory in a WAL directory.
var ordersDir = filepath.Join("topics", "6f7264657273")

type TopicsSuite struct {
	suite.Suite
}

func TestTopicsSuite(t *testing.T) {
	suite.Run(t, new(TopicsSuite))
}

// serve starts a server over dir, wired as run does, and returns its topics
// and API server with a connection to it.
func (s *TopicsSuite) serve(dir string, maxTopics int) (all *topics.Topics, api *server.Server, conn *grpc.ClientConn) {
	s.T().Helper()

	cfg := &config.Config{
		WALDir: dir, MaxTopics: maxTopics, DedupWindow: time.Hour, CacheSize: 64, SubscriberBuffer: 16,
		WALBatchSize: 16, WALMaxSegmentSize: 1 << 20, WALMaxRecordSize: 1 << 10,
		MaxGroups: 2, MaxGroupUnacked: 4,
	}
	quiet := logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})

	var wg sync.WaitGroup
	all, err := newTopics(cfg, quiet, func(err error) { s.Fail("a stream failed", err) }, func(_ string, str *stream.Stream) {
		wg.Go(func() { _ = str.Start(context.Background()) })
	})
	s.Require().NoError(err)
	s.Require().NoError(all.OpenAll(context.Background()))
	all.RunAll()
	s.Require().NoError(all.WaitForStart(context.Background(), stopWait))

	api = server.New(serverTopics{all})
	grpcServer := grpc.NewServer()
	pb.RegisterStreamServiceServer(grpcServer, api)
	lis := bufconn.Listen(1 << 20)
	wg.Go(func() { _ = grpcServer.Serve(lis) })

	conn, err = grpc.NewClient("passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)

	s.T().Cleanup(func() {
		_ = conn.Close()
		grpcServer.Stop()
		all.Stop(context.Background())
		wg.Wait()
		s.NoError(all.Close())
	})

	return all, api, conn
}

func inputs(keys ...uint64) []stratusclient.InputRecord {
	records := make([]stratusclient.InputRecord, 0, len(keys))
	for _, key := range keys {
		records = append(records, stratusclient.InputRecord{DedupKey: key, RawData: strconv.AppendUint(nil, key, 10)})
	}

	return records
}

// Every RPC acts only on the topic it names, and one without a topic acts on
// the WAL directory itself.
func (s *TopicsSuite) TestRPCsAreIsolated() {
	ctx := context.Background()
	dir := s.T().TempDir()
	_, _, conn := s.serve(dir, 4)
	client := stratusclient.New(conn)
	orders := stratusclient.WithTopic(ordersTopic)

	_, err := client.Add(ctx, inputs(1, 2, 3))
	s.Require().NoError(err)
	s.NoDirExists(filepath.Join(dir, "topics"))

	// Keys 1 and 2 are new to this topic, and its IDs start at 1.
	added, err := client.Add(ctx, inputs(1, 2, 20, 21, 22), orders)
	s.Require().NoError(err)
	s.Equal(stratusclient.Range{Start: 1, End: 5}, added.AddedRecords)
	s.Zero(added.DuplicateRecords)
	s.DirExists(filepath.Join(dir, ordersDir))
	_, err = client.Add(ctx, inputs(20), orders)
	s.Equal(codes.AlreadyExists, status.Code(err))

	records, err := client.ReadRange(ctx, 3, 3, 0, orders)
	s.Require().NoError(err)
	s.Equal([]stratusclient.OutputRecord{{ID: 3, RawData: []byte("20")}}, records)
	records, err = client.ReadRange(ctx, 3, 3, 0)
	s.Require().NoError(err)
	s.Equal([]stratusclient.OutputRecord{{ID: 3, RawData: []byte("3")}}, records)

	_, err = client.Delete(ctx, 4, orders)
	s.Require().NoError(err)

	tests := []struct {
		name     string
		opts     []stratusclient.CallOption
		expected stratusclient.Range
		count    uint64
	}{
		{name: "default", expected: stratusclient.Range{Start: 1, End: 3}, count: 3},
		{name: "empty topic", opts: []stratusclient.CallOption{stratusclient.WithTopic("")},
			expected: stratusclient.Range{Start: 1, End: 3}, count: 3},
		{name: "orders", opts: []stratusclient.CallOption{orders}, expected: stratusclient.Range{Start: 4, End: 5}, count: 2},
	}
	for _, tc := range tests {
		s.Run(tc.name, func() {
			info, err := client.GetStreamInfo(ctx, tc.opts...)
			s.Require().NoError(err)
			s.Equal(tc.expected, info.Range)
			s.Equal(tc.count, info.FSRecords)

			actual, err := client.ReconcileCache(ctx, tc.opts...)
			s.Require().NoError(err)
			s.Equal(tc.expected, actual)
		})
	}
}

// A tail gets only its topic's records, and a write to another topic does not
// wake it.
func (s *TopicsSuite) TestTailIsIsolated() {
	ctx, cancel := context.WithTimeout(context.Background(), stopWait)
	defer cancel()
	all, _, conn := s.serve(s.T().TempDir(), 4)
	client := stratusclient.New(conn)
	orders := stratusclient.WithTopic(ordersTopic)

	_, err := client.Add(ctx, inputs(1), orders)
	s.Require().NoError(err)
	str, err := all.Get(ordersTopic)
	s.Require().NoError(err)

	tail, err := client.ReadOffset(ctx, 1, 100, stopWait, orders)
	s.Require().NoError(err)
	s.Equal([]byte("1"), (<-tail.Records()).RawData)

	wake, stop := str.Watch()
	defer stop()
	_, err = client.Add(ctx, inputs(50))
	s.Require().NoError(err)
	select {
	case <-wake:
		s.Fail("woken by another topic's write")
	default:
	}

	_, err = client.Add(ctx, inputs(2), orders)
	s.Require().NoError(err)
	s.Equal(stratusclient.OutputRecord{ID: 2, RawData: []byte("2")}, <-tail.Records())
}

// Each refused request gets its status and makes no directory.
func (s *TopicsSuite) TestRefusals() {
	ctx := context.Background()
	dir := s.T().TempDir()
	_, api, conn := s.serve(dir, 0)
	client := stratusclient.New(conn)

	calls := map[string]func(opt stratusclient.CallOption) error{
		"Add": func(opt stratusclient.CallOption) error {
			_, err := client.Add(ctx, inputs(1), opt)
			return err
		},
		"ReadRange": func(opt stratusclient.CallOption) error {
			_, err := client.ReadRange(ctx, 1, 1, 0, opt)
			return err
		},
		"ReadOffset": func(opt stratusclient.CallOption) error {
			tail, err := client.ReadOffset(ctx, 1, 2, 0, opt)
			s.Require().NoError(err)
			for range tail.Records() {
				s.Fail("unexpected record")
			}

			return tail.Err()
		},
		"FindByTime": func(opt stratusclient.CallOption) error {
			_, err := client.FindByTime(ctx, time.Now(), time.Time{}, "", opt)
			return err
		},
		"Delete": func(opt stratusclient.CallOption) error {
			_, err := client.Delete(ctx, 1, opt)
			return err
		},
		"GetStreamInfo": func(opt stratusclient.CallOption) error {
			_, err := client.GetStreamInfo(ctx, opt)
			return err
		},
		"ReconcileCache": func(opt stratusclient.CallOption) error {
			_, err := client.ReconcileCache(ctx, opt)
			return err
		},
	}

	for name, call := range calls {
		s.Run(name, func() {
			expected := codes.NotFound
			if name == "Add" {
				expected = codes.ResourceExhausted
			}
			s.Equal(expected, status.Code(call(stratusclient.WithTopic(ordersTopic))))
			s.Equal(codes.InvalidArgument, status.Code(call(stratusclient.WithTopic(strings.Repeat("x", 128)))))
		})
	}

	_, err := client.Add(ctx, []stratusclient.InputRecord{{DedupKey: 1}}, stratusclient.WithTopic(ordersTopic))
	s.Equal(codes.InvalidArgument, status.Code(err))

	api.Shutdown()
	s.Equal(codes.Unavailable, status.Code(calls["Add"](stratusclient.WithTopic(ordersTopic))))
	s.NoDirExists(filepath.Join(dir, "topics"))
}

// A topic whose directory cannot be made fails that Add with INTERNAL, without
// the cause.
func (s *TopicsSuite) TestFailedCreateIsInternal() {
	dir := s.T().TempDir()
	// A file in place of the topics directory.
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "topics"), nil, 0o600))
	quiet := logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})
	all, err := newTopics(&config.Config{WALDir: dir, MaxTopics: 1, WALMaxRecordSize: 1 << 10}, quiet,
		func(error) {}, func(string, *stream.Stream) {})
	s.Require().NoError(err)

	_, err = server.New(serverTopics{all}).Add(context.Background(), &pb.AddRequest{
		Topic: ordersTopic, Records: []*pb.InputRecord{{DedupKey: 1, RawData: []byte("a")}},
	})
	s.Equal(codes.Internal, status.Code(err))
	s.Equal("internal error", status.Convert(err).Message())
}

// A client from before topics sends google.protobuf.Empty, which reads as the
// default topic.
func (s *TopicsSuite) TestEmptyRequestIsDefaultTopic() {
	ctx := context.Background()
	_, _, conn := s.serve(s.T().TempDir(), 4)
	_, err := stratusclient.New(conn).Add(ctx, inputs(1, 2))
	s.Require().NoError(err)

	var info pb.GetStreamInfoResponse
	s.Require().NoError(conn.Invoke(ctx, pb.StreamService_GetStreamInfo_FullMethodName, &emptypb.Empty{}, &info))
	s.Equal(uint64(2), info.GetInfo().GetRange().GetEnd())

	var reconciled pb.ReconcileCacheResponse
	s.Require().NoError(conn.Invoke(ctx, pb.StreamService_ReconcileCache_FullMethodName, &emptypb.Empty{}, &reconciled))
	s.Equal(uint64(2), reconciled.GetRange().GetEnd())
}

// startRun starts run over dir and returns a client of it and run's result.
func (s *TopicsSuite) startRun(dir string) (client *stratusclient.Client, result <-chan error) {
	s.T().Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	s.Require().NoError(err)
	addr := lis.Addr().String()
	s.Require().NoError(lis.Close())
	_, port, err := net.SplitHostPort(addr)
	s.Require().NoError(err)

	s.setRunConfig(map[string]string{"WAL_DIR": dir, "HOST": "127.0.0.1", "PORT": port, "WAL_MAX_SEGMENT_SIZE": "1"})

	done := make(chan error, 1)
	go func() { done <- run() }()

	client, err = stratusclient.Dial(addr, stratusclient.WithInsecure(),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = client.Close() })

	return client, done
}

// setRunConfig makes run read its settings from env only. run registers its
// flags on the global flag set, which takes each flag once.
func (s *TopicsSuite) setRunConfig(env map[string]string) {
	s.T().Helper()

	for name, value := range env {
		s.T().Setenv(name, value)
	}

	args, flags := os.Args, pflag.CommandLine
	os.Args = args[:1]
	pflag.CommandLine = pflag.NewFlagSet(args[0], pflag.ContinueOnError)
	s.T().Cleanup(func() { os.Args, pflag.CommandLine = args, flags })
}

func (s *TopicsSuite) waitRun(result <-chan error) error {
	s.T().Helper()

	select {
	case err := <-result:
		return err
	case <-time.After(2 * stopWait):
		s.FailNow("run did not return")
		return nil
	}
}

// A signal stops the server, with a topic created while it ran, and returns
// nil; a restart serves that topic's records again.
func (s *TopicsSuite) TestRunRestart() {
	ctx, cancel := context.WithTimeout(context.Background(), 4*stopWait)
	defer cancel()
	dir := s.T().TempDir()
	orders := stratusclient.WithTopic(ordersTopic)

	for i, expected := range []stratusclient.Range{{Start: 1, End: 1}, {Start: 1, End: 2}} {
		client, result := s.startRun(dir)
		added, err := client.Add(ctx, inputs(uint64(i)+1), orders)
		s.Require().NoError(err)
		s.Equal(expected, added.StreamRecords)

		s.Require().NoError(syscall.Kill(os.Getpid(), syscall.SIGTERM))
		s.NoError(s.waitRun(result))
	}
}

// linkOrders makes ordersTopic's directory in dir a link to target, as a topic
// kept on another disk is.
func (s *TopicsSuite) linkOrders(dir, target string) {
	s.T().Helper()

	s.Require().NoError(os.MkdirAll(filepath.Join(dir, "topics"), 0o750))
	s.Require().NoError(os.Symlink(target, filepath.Join(dir, ordersDir)))
}

// A topic linked to a directory on another disk keeps its records there and
// serves them again after a restart.
func (s *TopicsSuite) TestRunTopicOnLinkedDir() {
	ctx, cancel := context.WithTimeout(context.Background(), 4*stopWait)
	defer cancel()
	dir := s.T().TempDir()
	other := filepath.Join(s.T().TempDir(), "orders")
	s.Require().NoError(os.Mkdir(other, 0o750))
	s.linkOrders(dir, other)
	orders := stratusclient.WithTopic(ordersTopic)

	for i, expected := range []stratusclient.Range{{Start: 1, End: 1}, {Start: 1, End: 2}} {
		client, result := s.startRun(dir)
		added, err := client.Add(ctx, inputs(uint64(i)+1), orders)
		s.Require().NoError(err)
		s.Equal(expected, added.StreamRecords)

		s.Require().NoError(syscall.Kill(os.Getpid(), syscall.SIGTERM))
		s.NoError(s.waitRun(result))
	}

	entries, err := os.ReadDir(other)
	s.Require().NoError(err)
	s.NotEmpty(entries, "the topic's WAL is in the linked directory")
	info, err := os.Lstat(filepath.Join(dir, ordersDir))
	s.Require().NoError(err)
	s.Equal(os.ModeSymlink, info.Mode().Type())
}

// A topic that fails after startup, in WAL_DIR or on another disk, shuts the
// whole server down, and run returns its error, so the process exits non-zero.
func (s *TopicsSuite) TestRunFailsWithTopic() {
	if os.Geteuid() == 0 {
		s.T().Skip("root ignores directory permissions")
	}

	for _, linked := range []bool{false, true} {
		s.Run("linked "+strconv.FormatBool(linked), func() { s.runFailsWithTopic(linked) })
	}
}

func (s *TopicsSuite) runFailsWithTopic(linked bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*stopWait)
	defer cancel()
	dir := s.T().TempDir()
	if linked {
		s.linkOrders(dir, s.T().TempDir())
	}
	orders := stratusclient.WithTopic(ordersTopic)
	client, result := s.startRun(dir)

	_, err := client.Add(ctx, inputs(1), orders)
	s.Require().NoError(err)
	tail, err := client.ReadOffset(ctx, 1, 100, tailTimeout)
	s.Require().NoError(err)

	// Every segment holds one record, so the second append rolls and, with the
	// directory write-only, breaks the WAL (see TestRunStreamOnBrokenWAL).
	// Chmod follows a link to the directory it leads to.
	topicDir := filepath.Join(dir, ordersDir)
	s.Require().NoError(os.Chmod(topicDir, 0o300))
	_, err = client.Add(ctx, inputs(2), orders)
	s.Require().NoError(os.Chmod(topicDir, 0o700))
	s.Equal(codes.Unavailable, status.Code(err), err)

	actual := s.waitRun(result)
	s.ErrorIs(actual, stream.ErrFeedStopped)
	s.ErrorIs(actual, wal.ErrBroken)
	s.ErrorContains(actual, ordersTopic)

	// The default topic's tail ends with the server.
	for range tail.Records() {
		s.Fail("unexpected record")
	}
	s.Equal(codes.Unavailable, status.Code(tail.Err()), tail.Err())
}

// A gRPC port that stops working shuts the server down, and run returns its
// error, so the process exits non-zero.
func (s *TopicsSuite) TestRunFailsWithGRPCPort() {
	ctx, cancel := context.WithTimeout(context.Background(), 4*stopWait)
	defer cancel()

	opened := make(chan *failingListener, 1)
	listen = func(network, addr string) (net.Listener, error) {
		lis, err := net.Listen(network, addr)
		if err != nil {
			return nil, err
		}
		failing := &failingListener{Listener: lis, err: errors.New("accept failed"), closed: make(chan struct{})}
		opened <- failing
		return failing, nil
	}
	defer func() { listen = net.Listen }()

	client, result := s.startRun(s.T().TempDir())
	_, err := client.Add(ctx, inputs(1))
	s.Require().NoError(err)

	failing := <-opened
	failing.fail()
	s.ErrorIs(s.waitRun(result), failing.err)
}

// A server stopped before it serves, as by a signal while it starts, is a
// normal stop: an error here would be logged as an app error.
func (s *TopicsSuite) TestServeGRPCAfterStop() {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	s.Require().NoError(err)
	grpcServer := grpc.NewServer()
	grpcServer.Stop()

	s.NoError(serveGRPC(grpcServer, lis, func(err error) { s.Fail("unexpected failure", err) }))
}

// run refuses to start over a directory that is no topic, a topic linked to
// WAL_DIR, which would open its WAL twice, or a link whose target is missing.
func (s *TopicsSuite) TestRunRefusesBadDirectory() {
	tests := []struct {
		name     string
		setup    func(dir string)
		expected error
	}{
		{name: "not a topic", expected: topics.ErrBadDir, setup: func(dir string) {
			s.Require().NoError(os.MkdirAll(filepath.Join(dir, "topics", "orders"), 0o750))
		}},
		{name: "link to WAL_DIR", expected: topics.ErrSameDir, setup: func(dir string) { s.linkOrders(dir, dir) }},
		{name: "missing link target", expected: os.ErrNotExist, setup: func(dir string) {
			s.linkOrders(dir, filepath.Join(s.T().TempDir(), "unmounted"))
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			tc.setup(dir)
			s.setRunConfig(map[string]string{"WAL_DIR": dir, "PORT": "0"})

			s.ErrorIs(run(), tc.expected)
		})
	}
}

// max_topics is 64 unless set.
func (s *TopicsSuite) TestMaxTopicsDefault() {
	s.setRunConfig(map[string]string{"WAL_DIR": s.T().TempDir()})

	cfg, err := config.Load()
	s.Require().NoError(err)
	s.Equal(64, cfg.MaxTopics)
}

// start_timeout is 30s unless set, and zero or less fails the start.
func (s *TopicsSuite) TestStartTimeoutSetting() {
	tests := []struct {
		name        string
		env         map[string]string
		expected    time.Duration
		expectedErr error
	}{
		{name: "unset", expected: 30 * time.Second},
		{name: "set", env: map[string]string{"START_TIMEOUT": "10m"}, expected: 10 * time.Minute},
		{name: "zero", env: map[string]string{"START_TIMEOUT": "0s"}, expectedErr: config.ErrInvalidStartTimeout},
		{name: "negative", env: map[string]string{"START_TIMEOUT": "-1s"}, expectedErr: config.ErrInvalidStartTimeout},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			s.setRunConfig(map[string]string{"WAL_DIR": s.T().TempDir()})
			s.setRunConfig(tc.env)

			cfg, err := config.Load()
			if tc.expectedErr != nil {
				s.ErrorIs(err, tc.expectedErr)
				return
			}
			s.Require().NoError(err)
			s.Equal(tc.expected, cfg.StartTimeout)
		})
	}
}

// A topic an Add creates has 30s to start whatever start_timeout is: its
// creation holds up the lookups of every topic.
func (s *TopicsSuite) TestNewTopicIgnoresStartTimeout() {
	dir := s.T().TempDir()
	quiet := logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})

	synctest.Test(s.T(), func(*testing.T) {
		cfg := &config.Config{WALDir: dir, MaxTopics: 1, WALMaxRecordSize: 1 << 10, StartTimeout: time.Hour, MaxGroupUnacked: 1}
		var failed error
		// The stream is never started, so the creation waits its whole limit.
		all, err := newTopics(cfg, quiet, func(err error) { failed = err }, func(string, *stream.Stream) {})
		s.Require().NoError(err)
		defer func() { s.NoError(all.Close()) }()

		began := time.Now()
		_, err = all.GetOrCreate(context.Background(), ordersTopic, []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}})

		s.ErrorIs(err, topics.ErrStopping)
		s.ErrorIs(failed, context.DeadlineExceeded)
		s.Equal(30*time.Second, time.Since(began))
	})
}

// The first failure is the one run returns.
func (s *TopicsSuite) TestFailureKeepsFirst() {
	ctx, cancel := context.WithCancelCause(context.Background())
	f := &failure{cancel: cancel}
	s.NoError(f.Err())

	f.set(stream.ErrFeedStopped)
	f.set(io.EOF)
	s.Equal(stream.ErrFeedStopped, f.Err())
	s.Equal(stream.ErrFeedStopped, context.Cause(ctx))
}

// FindByTime answers from its own topic only, and a token still works after a
// restart.
func (s *TopicsSuite) TestFindByTimeTopics() {
	ctx := context.Background()
	dir := s.T().TempDir()
	orders := stratusclient.WithTopic(ordersTopic)
	start := time.Now().Add(-time.Minute)

	keys := make([]uint64, 0, 200)
	for key := range uint64(200) {
		keys = append(keys, key+1)
	}

	var token string
	s.Run("before restart", func() {
		_, _, conn := s.serve(dir, 4)
		client := stratusclient.New(conn)
		_, err := client.Add(ctx, inputs(1000))
		s.Require().NoError(err)
		_, err = client.Add(ctx, inputs(keys...), orders)
		s.Require().NoError(err)

		page, err := client.FindByTime(ctx, start, time.Time{}, "")
		s.Require().NoError(err)
		s.Require().Len(page.Records, 1)
		s.Equal([]byte("1000"), page.Records[0].RawData)
		s.Empty(page.NextToken)

		page, err = client.FindByTime(ctx, start, time.Time{}, "", orders)
		s.Require().NoError(err)
		s.Len(page.Records, storage.DefaultMaxRangeRecords)
		token = page.NextToken
	})

	s.Run("after restart", func() {
		_, _, conn := s.serve(dir, 4)
		page, err := stratusclient.New(conn).FindByTime(ctx, start, time.Time{}, token, orders)
		s.Require().NoError(err)
		s.Require().Len(page.Records, 200-storage.DefaultMaxRangeRecords)
		s.Equal(uint64(storage.DefaultMaxRangeRecords+1), page.Records[0].ID)
		s.Empty(page.NextToken)
	})
}

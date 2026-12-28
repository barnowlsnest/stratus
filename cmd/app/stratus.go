package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"os/signal"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/app/config"
	"github.com/barnowlsnest/stratus/cmd/app/health"
	"github.com/barnowlsnest/stratus/cmd/app/server"
	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
	"github.com/barnowlsnest/stratus/internal/topics"
)

const (
	stopTimeout = 5 * time.Second
	// newTopicTimeout is how long the stream of a topic an Add creates may take
	// to start. It is not start_timeout: a new topic has no records to load, and
	// its creation holds up the lookups of every topic.
	newTopicTimeout = 30 * time.Second

	addrField    = "addr"
	timeoutField = "timeout"

	pprofReadHeaderTimeout = 5 * time.Second
	// pprofWriteTimeout must outlast the longest ?seconds= a CPU profile or trace asks for.
	pprofWriteTimeout = 2 * time.Minute
)

// listen opens the health and gRPC ports. Only tests replace it, to make a
// listener fail.
var listen health.Listen = net.Listen

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	appCfg, err := config.Load()
	if err != nil {
		return err
	}

	mainCtx := context.Background()
	sigCtx, sigCancel := signal.NotifyContext(mainCtx, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	defer sigCancel()

	// sysCtx also ends when a stream, the health port or the gRPC port fails,
	// with that failure as its cause, so the server shuts down as on a signal.
	sysCtx, sysCancel := context.WithCancelCause(sigCtx)
	defer sysCancel(nil)

	appLogger, err := newLogger(appCfg)
	if err != nil {
		return err
	}

	// The cache loops have their own context, canceled only once gRPC has
	// stopped: an Add in progress waits for the loop to cache its records, so
	// stopping the loop at the signal left it waiting until its own deadline.
	streamCtx, streamCancel := context.WithCancel(mainCtx)
	defer streamCancel()

	var g errgroup.Group
	failed := &failure{cancel: sysCancel}

	// Before any WAL opens, so a long load does not look like a dead process,
	// and closed after them all.
	healthServer, err := health.Start(appCfg.HealthAddr, listen, appLogger, failed.set)
	if err != nil {
		return err
	}

	defer func() { _ = healthServer.Close() }()

	// A topic created by an Add joins g while g.Wait runs. That is safe: the
	// shutdown goroutine is in g too, and it waits for every Add to return.
	allTopics, err := newTopics(appCfg, appLogger, failed.set, func(name string, str *stream.Stream) {
		g.Go(func() error {
			return runStream(streamCtx, str.Start, func(err error) { failed.set(fmt.Errorf("topic %q: %w", name, err)) })
		})
	})
	if err != nil {
		return err
	}

	defer func() { _ = allTopics.Close() }()

	if err := allTopics.OpenAll(sysCtx); err != nil {
		return failed.or(err)
	}

	addr := net.JoinHostPort(appCfg.Host, strconv.Itoa(appCfg.Port))
	lis, err := listen("tcp", addr)
	if err != nil {
		return err
	}

	grpcServer, err := newGRPCServer(appCfg, appLogger)
	if err != nil {
		_ = lis.Close()
		return err
	}

	apiServer := server.New(serverTopics{allTopics})
	stratusv1.RegisterStreamServiceServer(grpcServer, apiServer)

	pprofServer := startPprof(appCfg, appLogger)

	stop := stopArgs{
		log:       appLogger,
		health:    healthServer,
		pprof:     pprofServer,
		grpc:      grpcServer,
		api:       apiServer,
		timeout:   appCfg.ShutdownTimeout,
		stopCache: streamCancel,
	}

	g.Go(func() error {
		<-sysCtx.Done()
		return shutdown(context.Cause(sysCtx), stop)
	})
	allTopics.RunAll()

	// If a stream never got ready (a signal, a failed Start or the start
	// timeout), nothing is served, but run still waits below for the shutdown
	// and the cache loads to end, so no WAL closes under its load.
	ready, startErr := waitForStream(sigCtx, sysCtx, allTopics, appCfg)
	if ready {
		g.Go(func() error {
			appLogger.Info("streams are ready")
			appLogger.Info("grpc: serving", logger.Field{Key: addrField, Value: addr})
			defer sysCancel(nil)
			healthServer.Ready()
			return serveGRPC(grpcServer, lis, failed.set)
		})
	} else {
		// The start timeout has not ended sysCtx yet; a signal or a failed
		// Start has, and this is then a no-op.
		sysCancel(startErr)
	}

	waitAndStop(&g, allTopics, appLogger)

	// A signal before the stream got ready is a normal stop: startErr is nil.
	if !ready {
		return startErr
	}

	// A failed live feed or port exits non-zero, so a supervisor restarts the process.
	return failed.Err()
}

// serveGRPC serves until the server is stopped. When serving ends any other
// way, fail is called with the error, so the process exits non-zero.
func serveGRPC(grpcServer *grpc.Server, lis net.Listener, fail func(error)) error {
	err := grpcServer.Serve(lis)
	// A signal can stop the server before Serve begins: a normal stop.
	if err == nil || errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}

	err = fmt.Errorf("grpc: serve: %w", err)
	fail(err)

	return err
}

// waitAndStop waits for the errgroup's goroutines, logging their error, then
// stops the streams, waiting up to stopTimeout for every Start to return.
func waitAndStop(g *errgroup.Group, allTopics *topics.Topics, appLogger *logger.Logger) {
	if err := g.Wait(); err != nil {
		appLogger.Error(fmt.Sprintf("app error: %s", err.Error()))
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), stopTimeout)
	defer stopCancel()

	appLogger.Info("stopping the streams: ", logger.Field{Key: timeoutField, Value: stopTimeout.String()})
	allTopics.Stop(stopCtx)
}

// failure keeps the first error of a stream, the health port or the gRPC port,
// which run returns, and shuts the server down with it as the cause.
type failure struct {
	cancel context.CancelCauseFunc
	mu     sync.Mutex
	err    error
}

func (f *failure) set(err error) {
	f.mu.Lock()
	if f.err == nil {
		f.err = err
	}
	f.mu.Unlock()

	f.cancel(err)
}

func (f *failure) Err() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.err
}

// or returns the first failure, or err if there is none. A failure cancels what
// is still starting, whose own err then says only that it was canceled.
func (f *failure) or(err error) error {
	if failed := f.Err(); failed != nil {
		return failed
	}

	return err
}

// startWaiter is the part of *topics.Topics that waitForStream uses.
type startWaiter interface {
	WaitForStart(ctx context.Context, timeout time.Duration) error
}

// waitForStream waits up to start_timeout for each stream's cache to be warm. A
// stream that failed to start ends sysCtx with its error as the cause, and that
// error is returned instead of sysCtx's. A signal (sigCtx ending first) is a
// normal stop: ready is false and err is nil.
func waitForStream(sigCtx, sysCtx context.Context, str startWaiter, appCfg *config.Config) (ready bool, err error) {
	err = str.WaitForStart(sysCtx, appCfg.StartTimeout)
	if err == nil {
		return true, nil
	}

	cause := context.Cause(sysCtx)
	if sigCtx.Err() != nil && errors.Is(cause, context.Cause(sigCtx)) {
		return false, nil
	}

	if cause != nil {
		return false, cause
	}

	return false, err
}

// runStream runs the stream's cache loop through start. If the loop ends with
// an error, cancel shuts the server down with that error as the cause. A cache
// load cut short because ctx was canceled is a normal stop, not an error.
func runStream(ctx context.Context, start func(context.Context) error, cancel context.CancelCauseFunc) error {
	err := start(ctx)
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
	}

	if err != nil {
		cancel(err)
	}

	return err
}

// stopArgs is what shutdown stops: the health server (nil when disabled), which
// is only made not ready, the pprof server (nil when disabled), the gRPC server and its API server, bounded by timeout, and then the stream's
// cache loop through stopCache.
type stopArgs struct {
	log       *logger.Logger
	health    *health.Server
	pprof     *http.Server
	grpc      *grpc.Server
	api       *server.Server
	timeout   time.Duration
	stopCache func()
}

// shutdown makes the server not ready, stops pprof, then gRPC and the cache loop (see stopServing), once
// cause has ended the signal context. It returns nil: a signal is a normal
// stop, and returning its context error made run log it as an app error.
func shutdown(cause error, a stopArgs) error {
	a.log.Info(fmt.Sprintf("shutting down: %s", cause.Error()))
	a.health.NotReady()
	stopPprof(a.pprof, a.log)
	if stopServing(a) {
		a.log.Warn("grpc: open RPCs did not finish in time, forced a stop",
			logger.Field{Key: timeoutField, Value: a.timeout.String()})
	}

	return nil
}

// stopServing stops gRPC (see stopGRPC), then the stream's cache loop through
// stopCache. The loop stops last because an Add in progress waits for it to
// cache its records. It reports whether the gRPC stop was forced.
func stopServing(a stopArgs) (forced bool) {
	forced = stopGRPC(a)
	a.stopCache()

	return forced
}

// stopGRPC ends the ReadOffset tails and ReadGroup streams, then waits up to
// timeout for the other open RPCs to finish before forcing a stop. It reports
// whether it forced one. A forced stop cancels the RPCs left and waits for their handlers to return,
// so the stream and WAL never close under one. That wait is bounded: every
// handler returns once canceled, except for a WAL write or cut the writer has
// already accepted, which runs to completion.
func stopGRPC(a stopArgs) (forced bool) {
	a.api.Shutdown()

	done := make(chan struct{})
	go func() {
		a.grpc.GracefulStop()
		close(done)
	}()

	timer := time.NewTimer(a.timeout)
	defer timer.Stop()

	select {
	case <-done:
		return false
	case <-timer.C:
		a.grpc.Stop()
		<-done
		return true
	}
}

func newLogger(cfg *config.Config) (*logger.Logger, error) {
	level, err := logger.LogLevelFromString(cfg.LogLevel)
	if err != nil {
		return nil, err
	}

	appLogger := logger.New(logger.Config{
		Level:      level,
		Format:     logger.TextFormat,
		BufferSize: 0,
		UseUTC:     true,
	})

	return appLogger, nil
}

func newGRPCServer(cfg *config.Config, appLogger *logger.Logger) (*grpc.Server, error) {
	var opts []grpc.ServerOption

	if cfg.TLSEnabled() {
		creds, err := credentials.NewServerTLSFromFile(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load tls credentials: %w", err)
		}

		opts = append(opts, grpc.Creds(creds))
	} else {
		appLogger.Warn("grpc: TLS disabled, traffic (including the auth token) is plaintext")
	}

	if cfg.AuthToken == "" {
		appLogger.Warn("grpc: authentication disabled, set AUTH_TOKEN to require it")
	}

	unary, streaming := serverInterceptors(cfg.AuthToken, appLogger)

	// Keepalive and a stream cap: idle ReadOffset streams otherwise die behind
	// NAT/LBs, and unbounded concurrent streams let watcher fan-out grow without limit.
	opts = append(opts,
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    cfg.GRPCKeepaliveTime,
			Timeout: cfg.GRPCKeepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             cfg.GRPCKeepaliveMinTime,
			PermitWithoutStream: true,
		}),
		grpc.MaxConcurrentStreams(uint32(cfg.MaxConcurrentStreams)), //nolint:gosec // config-validated positive int
		grpc.MaxRecvMsgSize(cfg.GRPCMaxRecvMsgSize),
		grpc.ChainUnaryInterceptor(unary...),
		grpc.ChainStreamInterceptor(streaming...),
	)

	return grpc.NewServer(opts...), nil
}

// serverInterceptors returns the gRPC interceptors in the order they run.
// Recovery runs first, so a panic anywhere in an RPC, the auth check included,
// fails only that RPC. The auth check runs only when token is set.
func serverInterceptors(
	token string, appLogger *logger.Logger,
) (unary []grpc.UnaryServerInterceptor, streaming []grpc.StreamServerInterceptor) {
	unary = []grpc.UnaryServerInterceptor{server.UnaryRecoveryInterceptor(appLogger)}
	streaming = []grpc.StreamServerInterceptor{server.StreamRecoveryInterceptor(appLogger)}
	if token != "" {
		unary = append(unary, server.UnaryAuthInterceptor(token))
		streaming = append(streaming, server.StreamAuthInterceptor(token))
	}

	return unary, streaming
}

// serverTopics is *topics.Topics as the server sees it.
type serverTopics struct {
	*topics.Topics
}

func (t serverTopics) Get(name string) (server.Stream, error) {
	str, err := t.Topics.Get(name)
	if err != nil {
		return nil, err
	}

	return str, nil
}

func (t serverTopics) GetOrCreate(ctx context.Context, name string, records []*storage.Record) (server.Stream, error) {
	str, err := t.Topics.GetOrCreate(ctx, name, records)
	if err != nil {
		return nil, err
	}

	return str, nil
}

// newTopics builds the set of topics. run starts a stream's cache loop, and
// fail shuts the server down when a new topic's stream does not start.
func newTopics(
	appCfg *config.Config, appLogger *logger.Logger, fail func(error), run func(string, *stream.Stream),
) (*topics.Topics, error) {
	return topics.New(
		topics.WithDir(appCfg.WALDir),
		topics.WithMaxTopics(appCfg.MaxTopics),
		topics.WithMaxRecordSize(appCfg.WALMaxRecordSize),
		topics.WithStartTimeout(newTopicTimeout),
		topics.WithRun(run),
		topics.WithFail(fail),
		topics.WithOpen(func(ctx context.Context, dir string) (*topics.Topic, error) {
			return openTopic(ctx, dir, appCfg, appLogger)
		}),
	)
}

// openTopic opens the WAL in dir, builds the stream over it and loads the
// topic's consumer groups. On an error it leaves no WAL open.
func openTopic(ctx context.Context, dir string, appCfg *config.Config, appLogger *logger.Logger) (*topics.Topic, error) {
	w, err := newWAL(dir, appCfg, appLogger)
	if err != nil {
		return nil, err
	}

	walStorage, err := newStorage(ctx, dir, w, appCfg, dedup.New(appCfg.DedupWindow))
	if err != nil {
		_ = w.Close()
		return nil, err
	}

	walStream, err := newStream(walStorage, appCfg)
	if err != nil {
		_ = w.Close()
		return nil, err
	}

	topicGroups, err := newGroups(dir, walStorage, walStream, appCfg)
	if err != nil {
		_ = w.Close()
		return nil, err
	}

	return &topics.Topic{Stream: walStream, Groups: topicGroups, Close: w.Close}, nil
}

func newWAL(dir string, appCfg *config.Config, appLogger *logger.Logger) (*wal.WAL, error) {
	w, re, err := wal.Open(dir,
		wal.WithBatchSize(appCfg.WALBatchSize),
		wal.WithMaxSegmentSize(appCfg.WALMaxSegmentSize),
		wal.WithMaxRecordSize(appCfg.WALMaxRecordSize),
		wal.WithLogger(appLogger),
	)
	if err != nil {
		return nil, err
	}

	appLogger.Info("wal: opened",
		logger.StringField("wal_dir", dir),
		logger.Uint64Field("entries_recovered", re.EntriesRecovered),
		logger.IntField("segments_removed", re.SegmentsRemoved),
		logger.Uint64Field("first_lsn", re.FirstLSN),
		logger.Uint64Field("last_lsn", re.LastLSN),
	)

	return w, nil
}

// newStorage builds the storage; a max_batch_read_size or max_range_records of
// zero or less keeps the storage's default. ctx is the signal context, so a
// shutdown signal stops the dedup key reload at startup.
func newStorage(
	ctx context.Context, dir string, w *wal.WAL, appCfg *config.Config, d *dedup.Deduplicator,
) (*storage.Storage, error) {
	return storage.New(ctx,
		storage.WithDeduplicator(d),
		storage.WithWAL(w),
		storage.WithDir(dir),
		storage.WithMaxReadBatchSize(uint64(max(appCfg.MaxBatchReadSize, 0))),
		storage.WithMaxRangeRecords(uint64(max(appCfg.MaxRangeRecords, 0))),
	)
}

func newStream(s *storage.Storage, appCfg *config.Config) (*stream.Stream, error) {
	return stream.New(
		stream.WithStorage(s),
		stream.WithCache(ring.New[storage.Record](appCfg.CacheSize)),
		stream.WithCacheSize(appCfg.CacheSize),
		stream.WithSubscriberBuffer(appCfg.SubscriberBuffer),
		stream.WithMaxReadBytes(appCfg.MaxReadBytes),
	)
}

// newGroups loads the consumer groups kept in dir. They are checked against the
// last ID in the WAL: the stream has not started, so it has none to read yet.
func newGroups(dir string, s *storage.Storage, str *stream.Stream, appCfg *config.Config) (*groups.Groups, error) {
	all, err := groups.New(
		groups.WithDir(dir),
		groups.WithMaxGroups(appCfg.MaxGroups),
		groups.WithMaxUnacked(appCfg.MaxGroupUnacked),
		groups.WithRange(str.ReadableRange),
	)
	if err != nil {
		return nil, err
	}

	_, last := s.Range()
	if err := all.Load(last); err != nil {
		return nil, err
	}

	return all, nil
}

// startPprof serves the pprof handlers on cfg.PprofAddr and returns the server,
// or nil when pprof is disabled or cannot listen. Its failures are only logged,
// so streaming never stops because of the profiling endpoint.
func startPprof(cfg *config.Config, appLogger *logger.Logger) *http.Server {
	if cfg.PprofAddr == "" {
		return nil
	}

	runtime.SetBlockProfileRate(cfg.PprofBlockRate)
	runtime.SetMutexProfileFraction(cfg.PprofMutexFrac)

	lis, err := net.Listen("tcp", cfg.PprofAddr)
	if err != nil {
		appLogger.Error(fmt.Sprintf("pprof: listen: %s", err.Error()))
		return nil
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: pprofReadHeaderTimeout,
		WriteTimeout:      pprofWriteTimeout,
	}

	go func() {
		appLogger.Info("pprof: serving", logger.Field{Key: addrField, Value: cfg.PprofAddr})
		if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			appLogger.Error(fmt.Sprintf("pprof: serve: %s", err.Error()))
		}
	}()

	return srv
}

// stopPprof shuts the pprof server down within stopTimeout; a nil server is a no-op.
func stopPprof(srv *http.Server, appLogger *logger.Logger) {
	if srv == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		appLogger.Error(fmt.Sprintf("pprof: shutdown: %s", err.Error()))
	}
}

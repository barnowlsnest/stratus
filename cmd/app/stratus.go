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
	"github.com/barnowlsnest/stratus/cmd/app/server"
	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

const (
	stopTimeout  = 5 * time.Second
	startTimeout = 30 * time.Second

	addrField    = "addr"
	timeoutField = "timeout"

	pprofReadHeaderTimeout = 5 * time.Second
	// pprofWriteTimeout must outlast the longest ?seconds= a CPU profile or trace asks for.
	pprofWriteTimeout = 2 * time.Minute
)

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

	// sysCtx also ends when the stream's live feed fails, with that failure as
	// its cause, so the server shuts down as on a signal.
	sysCtx, sysCancel := context.WithCancelCause(sigCtx)
	defer sysCancel(nil)

	appLogger, err := newLogger(appCfg)
	if err != nil {
		return err
	}

	w, err := newWAL(appCfg, appLogger)
	if err != nil {
		return err
	}

	defer func() { _ = w.Close() }()

	walStorage, err := newStorage(sysCtx, w, appCfg, dedup.New(appCfg.DedupWindow))
	if err != nil {
		return err
	}

	walStream, err := newStream(walStorage, appCfg)
	if err != nil {
		return err
	}

	addr := net.JoinHostPort(appCfg.Host, strconv.Itoa(appCfg.Port))
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	grpcServer, err := newGRPCServer(appCfg, appLogger)
	if err != nil {
		_ = lis.Close()
		return err
	}

	apiServer := server.New(walStream)
	stratusv1.RegisterStreamServiceServer(grpcServer, apiServer)

	pprofServer := startPprof(appCfg, appLogger)

	// The cache loop has its own context, canceled only once gRPC has stopped:
	// an Add in progress waits for the loop to cache its records, so stopping
	// the loop at the signal left it waiting until its own deadline.
	streamCtx, streamCancel := context.WithCancel(mainCtx)
	defer streamCancel()

	stop := stopArgs{
		log:       appLogger,
		pprof:     pprofServer,
		grpc:      grpcServer,
		api:       apiServer,
		timeout:   appCfg.ShutdownTimeout,
		stopCache: streamCancel,
	}

	var (
		g         errgroup.Group
		streamErr error
	)
	g.Go(func() error {
		<-sysCtx.Done()
		return shutdown(context.Cause(sysCtx), stop)
	})
	g.Go(func() error {
		streamErr = runStream(streamCtx, walStream.Start, sysCancel)
		return streamErr
	})

	// If the stream never got ready (a signal, a failed Start or the start
	// timeout), nothing is served, but run still waits below for the shutdown
	// and the cache load to end, so the WAL never closes under the load.
	ready, startErr := waitForStream(sigCtx, sysCtx, walStream, startTimeout)
	if ready {
		g.Go(func() error {
			appLogger.Info("stream is ready")
			appLogger.Info("grpc: serving", logger.Field{Key: addrField, Value: addr})
			defer sysCancel(nil)
			return grpcServer.Serve(lis)
		})
	} else {
		// The start timeout has not ended sysCtx yet; a signal or a failed
		// Start has, and this is then a no-op.
		sysCancel(startErr)
	}

	waitAndStop(&g, walStream, appLogger)

	// A signal before the stream got ready is a normal stop: startErr is nil.
	if !ready {
		return startErr
	}

	// A failed live feed exits non-zero, so a supervisor restarts the process.
	return streamErr
}

// waitAndStop waits for the errgroup's goroutines, logging their error, then
// stops the stream, waiting up to stopTimeout for Start to return.
func waitAndStop(g *errgroup.Group, str *stream.Stream, appLogger *logger.Logger) {
	if err := g.Wait(); err != nil {
		appLogger.Error(fmt.Sprintf("app error: %s", err.Error()))
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), stopTimeout)
	defer stopCancel()

	appLogger.Info("stoping the stream: ", logger.Field{Key: timeoutField, Value: stopTimeout.String()})
	str.Stop(stopCtx)
}

// startWaiter is the part of *stream.Stream that waitForStream uses.
type startWaiter interface {
	WaitForStart(ctx context.Context, timeout time.Duration) error
}

// waitForStream waits up to timeout for the stream's cache to be warm. A
// stream that failed to start ends sysCtx with its error as the cause, and that
// error is returned instead of sysCtx's. A signal (sigCtx ending first) is a
// normal stop: ready is false and err is nil.
func waitForStream(sigCtx, sysCtx context.Context, str startWaiter, timeout time.Duration) (ready bool, err error) {
	err = str.WaitForStart(sysCtx, timeout)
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

// stopArgs is what shutdown stops: the pprof server (nil when disabled), the
// gRPC server and its API server, bounded by timeout, and then the stream's
// cache loop through stopCache.
type stopArgs struct {
	log       *logger.Logger
	pprof     *http.Server
	grpc      *grpc.Server
	api       *server.Server
	timeout   time.Duration
	stopCache func()
}

// shutdown stops pprof, then gRPC and the cache loop (see stopServing), once
// cause has ended the signal context. It returns nil: a signal is a normal
// stop, and returning its context error made run log it as an app error.
func shutdown(cause error, a stopArgs) error {
	a.log.Info(fmt.Sprintf("shutting down: %s", cause.Error()))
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

// stopGRPC ends the ReadOffset tails, then waits up to timeout for the other
// open RPCs to finish before forcing a stop. It reports whether it forced one.
// A forced stop cancels the RPCs left and waits for their handlers to return,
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

func newWAL(appCfg *config.Config, appLogger *logger.Logger) (*wal.WAL, error) {
	w, re, err := wal.Open(appCfg.WALDir,
		wal.WithBatchSize(appCfg.WALBatchSize),
		wal.WithMaxSegmentSize(appCfg.WALMaxSegmentSize),
		wal.WithMaxRecordSize(appCfg.WALMaxRecordSize),
		wal.WithLogger(appLogger),
	)
	if err != nil {
		return nil, err
	}

	appLogger.Info("wal: opened",
		logger.StringField("wal_dir", appCfg.WALDir),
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
	ctx context.Context, w *wal.WAL, appCfg *config.Config, d *dedup.Deduplicator,
) (*storage.Storage, error) {
	return storage.New(ctx,
		storage.WithDeduplicator(d),
		storage.WithWAL(w),
		storage.WithDir(appCfg.WALDir),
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

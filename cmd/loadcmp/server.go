package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

const (
	localhost = "127.0.0.1"

	// connections is how many connections the tails share.
	connections = 8

	// The flow-control windows stratusv1.Dial sets, so the load reads like the Go client.
	streamWindowSize = 1 << 20
	connWindowSize   = 8 << 20

	connectRetry = 20 * time.Millisecond
	// connectTimeout is gRPC's default. grpc.ConnectParams drops it when unset,
	// and an attempt then gets only connectRetry, too short under load.
	connectTimeout = 20 * time.Second

	payloadSize  = 100
	preloadAdds  = 10
	preloadBatch = 500

	// stopTimeout is how long a server may take to stop before it is killed. It
	// is longer than the server's default shutdown_timeout.
	stopTimeout = 45 * time.Second
)

var errServerExited = errors.New("server exited")

type (
	// server is a running stratus process with its own temporary WAL.
	server struct {
		cmd     *exec.Cmd
		cancel  context.CancelFunc // asks the process to stop
		done    chan struct{}      // closed once the process has exited
		walDir  string
		conns   []*grpc.ClientConn
		clients []pb.StreamServiceClient
		lastKey uint64
	}

	// usage is what a server process used from its start to its exit.
	usage struct {
		cpu     time.Duration
		peakRSS float64 // MiB
	}
)

// startServer starts the binary at path on a free port and preloads its stream.
// The server is asked to stop when ctx ends. Unless it returns an error, the
// caller must call stop, also after ctx ends.
func startServer(ctx context.Context, path string) (*server, error) {
	port, err := freePort(ctx)
	if err != nil {
		return nil, err
	}
	walDir, err := os.MkdirTemp("", "loadcmp")
	if err != nil {
		return nil, err
	}

	cmdCtx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(cmdCtx, path) //nolint:gosec // the caller's own build
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = stopTimeout
	// Other server settings, such as CACHE_SIZE, pass through to both builds.
	cmd.Env = append(os.Environ(), "HOST="+localhost, "PORT="+strconv.Itoa(port), "WAL_DIR="+walDir, "LOG_LEVEL=error",
		"AUTH_TOKEN=", "TLS_CERT_FILE=", "TLS_KEY_FILE=", "PPROF_ADDR=")
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		cancel()

		return nil, errors.Join(err, os.RemoveAll(walDir))
	}

	s := &server{cmd: cmd, cancel: cancel, done: make(chan struct{}), walDir: walDir}
	go func() {
		defer close(s.done)
		_ = cmd.Wait() // stop reads the outcome from cmd.ProcessState
	}()

	if err := s.prepare(ctx, net.JoinHostPort(localhost, strconv.Itoa(port))); err != nil {
		_, stopErr := s.stop()

		return nil, errors.Join(err, stopErr)
	}

	return s, nil
}

func freePort(ctx context.Context) (int, error) {
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "tcp", net.JoinHostPort(localhost, "0"))
	if err != nil {
		return 0, err
	}
	addr, ok := l.Addr().(*net.TCPAddr)
	if !ok {
		return 0, errors.Join(fmt.Errorf("unexpected listener address %v", l.Addr()), l.Close())
	}

	return addr.Port, l.Close()
}

// prepare connects to the server, waits until it serves and fills its cache.
func (s *server) prepare(ctx context.Context, addr string) error {
	// The first attempt usually comes before the server listens, and gRPC's
	// default waits a second before the next one.
	retry := grpc.ConnectParams{
		Backoff:           backoff.Config{BaseDelay: connectRetry, Multiplier: 1, MaxDelay: connectRetry},
		MinConnectTimeout: connectTimeout,
	}
	for range connections {
		conn, err := grpc.NewClient(addr,
			grpc.WithConnectParams(retry),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithInitialWindowSize(streamWindowSize),
			grpc.WithInitialConnWindowSize(connWindowSize))
		if err != nil {
			return err
		}
		s.conns = append(s.conns, conn)
		s.clients = append(s.clients, pb.NewStreamServiceClient(conn))
	}

	if err := s.waitReady(ctx); err != nil {
		return err
	}
	for range preloadAdds {
		if _, err := s.add(ctx, preloadBatch); err != nil {
			return err
		}
	}

	return nil
}

// waitReady returns once the server answers, or at once when it has exited.
func (s *server) waitReady(ctx context.Context) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		select {
		case <-s.done:
			cancel(errServerExited)
		case <-ctx.Done():
		}
	}()

	if _, err := s.clients[0].GetStreamInfo(ctx, &emptypb.Empty{}, grpc.WaitForReady(true)); err != nil {
		return errors.Join(err, context.Cause(ctx))
	}

	return nil
}

// client returns the client a tail uses, spreading the tails over the connections.
func (s *server) client(tail int) pb.StreamServiceClient {
	return s.clients[tail%len(s.clients)]
}

// add writes n records whose payloads start with the time they were sent, and
// returns the last ID. It is not safe for concurrent use.
func (s *server) add(ctx context.Context, n int) (uint64, error) {
	payload := make([]byte, payloadSize)
	binary.LittleEndian.PutUint64(payload, uint64(time.Now().UnixNano())) //nolint:gosec // positive until 2262
	records := make([]*pb.InputRecord, n)
	for i := range records {
		s.lastKey++
		records[i] = &pb.InputRecord{DedupKey: s.lastKey, RawData: payload}
	}

	resp, err := s.clients[0].Add(ctx, &pb.AddRequest{Records: records})
	if err != nil {
		return 0, fmt.Errorf("add: %w", err)
	}

	return resp.GetAddedRecords().GetEnd(), nil
}

// stop ends the server, removes its WAL and returns what the process used.
func (s *server) stop() (usage, error) {
	var errs []error
	for _, conn := range s.conns {
		errs = append(errs, conn.Close())
	}

	s.cancel()
	<-s.done
	state := s.cmd.ProcessState
	if !state.Success() {
		errs = append(errs, fmt.Errorf("%w: %s", errServerExited, state))
	}
	errs = append(errs, os.RemoveAll(s.walDir))

	return usage{cpu: state.UserTime() + state.SystemTime(), peakRSS: peakRSS(state)}, errors.Join(errs...)
}

// peakRSS returns the most memory an exited process held, in MiB.
func peakRSS(state *os.ProcessState) float64 {
	ru, ok := state.SysUsage().(*syscall.Rusage)
	if !ok {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return float64(ru.Maxrss) / (1 << 20) // bytes
	}

	return float64(ru.Maxrss) / (1 << 10) // KiB
}

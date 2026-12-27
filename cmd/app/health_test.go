package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/app/config"
	"github.com/barnowlsnest/stratus/cmd/app/health"
)

const pollEvery = 10 * time.Millisecond

// probe returns the status code of a path on addr, or 0 when nothing answers.
func probe(addr, path string) int {
	client := &http.Client{Timeout: stopWait, Transport: &http.Transport{DisableKeepAlives: true}}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+path, http.NoBody)
	if err != nil {
		return 0
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()

	return resp.StatusCode
}

// freeAddr returns a loopback address nothing listens on.
func freeAddr(s *suite.Suite) string {
	s.T().Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	s.Require().NoError(err)
	defer func() { _ = lis.Close() }()

	return lis.Addr().String()
}

// During shutdown the server is not ready by the time tails end, and stays
// alive while an open Add still runs.
func (s *StopSuite) TestHealthDuringShutdown() {
	quiet := logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})
	addr := freeAddr(&s.Suite)
	healthServer, err := health.Start(addr, net.Listen, quiet, func(err error) { s.Fail("unexpected failure", err) })
	s.Require().NoError(err)
	defer func() { _ = healthServer.Close() }()
	healthServer.Ready()
	s.Equal(http.StatusOK, probe(addr, health.ReadyPath))

	str := newStopStream(-1)
	grpcServer, apiServer, client := s.serve(str)
	tail, err := client.ReadOffset(context.Background(), &stratusv1.ReadOffsetRequest{
		StartId: 1, MaxRecords: 1 << 40, Timeout: durationpb.New(tailTimeout),
	})
	s.Require().NoError(err)
	s.waitFor(str.watching, "tail")
	addCtx, cancelAdd := context.WithCancel(context.Background())
	defer cancelAdd()
	go func() {
		_, _ = client.Add(addCtx, &stratusv1.AddRequest{Records: []*stratusv1.InputRecord{{DedupKey: 1, RawData: []byte("v")}}})
	}()
	s.waitFor(str.adding, "add")

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = shutdown(context.Canceled, stopArgs{
			log: quiet, health: healthServer, grpc: grpcServer, api: apiServer, timeout: 2 * stopWait,
			stopCache: func() {},
		})
	}()

	s.Equal(codes.Unavailable, status.Code(s.receiveErr(tail)))
	s.Equal(http.StatusServiceUnavailable, probe(addr, health.ReadyPath))
	s.Equal(http.StatusOK, probe(addr, health.LivePath))
	select {
	case <-done:
		s.Fail("shutdown did not wait for the add")
	default:
	}

	cancelAdd()
	s.waitFor(done, "shutdown")
}

// writeCert writes a self-signed certificate and its key to files.
func (s *TopicsSuite) writeCert() (certFile, keyFile string) {
	s.T().Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	s.Require().NoError(err)
	now := time.Now()
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	cert, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	s.Require().NoError(err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	s.Require().NoError(err)

	dir := s.T().TempDir()
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	s.Require().NoError(os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}), 0o600))
	s.Require().NoError(os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))

	return certFile, keyFile
}

// holdStart makes the next run over dir wait where storage reads its format
// file, by putting a named pipe in its place, until release is called.
func (s *TopicsSuite) holdStart(dir string) (release func()) {
	s.T().Helper()

	path := filepath.Join(dir, "stratus.format")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		data = []byte("0\n")
	} else {
		s.Require().NoError(err)
		s.Require().NoError(os.Remove(path))
	}
	s.Require().NoError(syscall.Mkfifo(path, 0o600))

	return func() {
		s.T().Helper()

		// Without O_NONBLOCK this would wait forever if run has already returned.
		deadline := time.Now().Add(stopWait)
		pipe, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		for errors.Is(err, syscall.ENXIO) && time.Now().Before(deadline) {
			time.Sleep(pollEvery)
			pipe, err = os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		}
		s.Require().NoError(err, "run is not reading the format file")
		_, err = pipe.Write(data)
		s.Require().NoError(err)
		s.Require().NoError(pipe.Close())
	}
}

// run answers probes, without a token or TLS, while a WAL is still being
// opened: alive but not ready. It is ready once the streams have started, and
// the port is closed when it returns.
func (s *TopicsSuite) TestRunHealth() {
	dir := s.T().TempDir()
	release := s.holdStart(dir)
	certFile, keyFile := s.writeCert()
	addr := freeAddr(&s.Suite)
	s.setRunConfig(map[string]string{
		"HEALTH_ADDR": addr, "AUTH_TOKEN": "secret", "TLS_CERT_FILE": certFile, "TLS_KEY_FILE": keyFile,
	})
	_, result := s.startRun(dir)

	s.Require().Eventually(func() bool { return probe(addr, health.LivePath) == http.StatusOK }, stopWait, pollEvery)
	s.Equal(http.StatusServiceUnavailable, probe(addr, health.ReadyPath))

	release()
	s.Eventually(func() bool { return probe(addr, health.ReadyPath) == http.StatusOK }, stopWait, pollEvery)
	s.Equal(http.StatusOK, probe(addr, health.LivePath))

	s.Require().NoError(syscall.Kill(os.Getpid(), syscall.SIGTERM))
	s.NoError(s.waitRun(result))
	s.Zero(probe(addr, health.LivePath), "the health port is closed")
}

// A health port that is taken fails the start before any WAL opens: the
// directory, which run would refuse, is not looked at.
func (s *TopicsSuite) TestRunHealthPortTaken() {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	s.Require().NoError(err)
	defer func() { _ = lis.Close() }()
	dir := s.T().TempDir()
	s.linkOrders(dir, dir)
	s.setRunConfig(map[string]string{"WAL_DIR": dir, "PORT": "0", "HEALTH_ADDR": lis.Addr().String()})

	s.ErrorIs(run(), syscall.EADDRINUSE)
}

// failingListener works until fail is called; Accept then returns err. closed
// is closed once its server has stopped serving.
type failingListener struct {
	net.Listener
	err    error
	failed atomic.Bool
	once   sync.Once
	closed chan struct{}
}

func (l *failingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil && l.failed.Load() {
		return nil, l.err
	}

	return conn, err
}

func (l *failingListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

func (l *failingListener) fail() {
	l.failed.Store(true)
	_ = l.Listener.Close()
}

// A health port that stops working, while the WAL is still being opened or
// later, shuts the server down, and run returns the port's error.
func (s *TopicsSuite) TestRunFailsWithHealthPort() {
	for _, tc := range []struct {
		name    string
		opening bool
	}{{name: "opening the WAL", opening: true}, {name: "serving"}} {
		s.Run(tc.name, func() {
			ctx, cancel := context.WithTimeout(context.Background(), 4*stopWait)
			defer cancel()
			dir := s.T().TempDir()

			// A record to restore the dedup key of, which a canceled start does not finish.
			client, result := s.startRun(dir)
			_, err := client.Add(ctx, inputs(1))
			s.Require().NoError(err)
			s.Require().NoError(syscall.Kill(os.Getpid(), syscall.SIGTERM))
			s.Require().NoError(s.waitRun(result))

			lis, err := net.Listen("tcp", "127.0.0.1:0")
			s.Require().NoError(err)
			failing := &failingListener{Listener: lis, err: errors.New("accept failed"), closed: make(chan struct{})}
			addr := lis.Addr().String()
			listen = func(network, address string) (net.Listener, error) {
				if address == addr {
					return failing, nil
				}
				return net.Listen(network, address)
			}
			defer func() { listen = net.Listen }()
			s.setRunConfig(map[string]string{"HEALTH_ADDR": addr})

			release := func() {}
			path := health.ReadyPath
			if tc.opening {
				release = s.holdStart(dir)
				path = health.LivePath
			}
			_, result = s.startRun(dir)
			s.Require().Eventually(func() bool { return probe(addr, path) == http.StatusOK }, stopWait, pollEvery)

			failing.fail()
			select {
			case <-failing.closed:
			case <-time.After(stopWait):
				s.FailNow("the health server did not stop")
			}
			release()

			s.ErrorIs(s.waitRun(result), failing.err)
		})
	}
}

// The endpoints are off unless health_addr is set.
func (s *TopicsSuite) TestHealthAddrDefault() {
	s.setRunConfig(map[string]string{"WAL_DIR": s.T().TempDir()})

	cfg, err := config.Load()
	s.Require().NoError(err)
	s.Empty(cfg.HealthAddr)
}

package health

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/stretchr/testify/suite"
)

const failWait = 5 * time.Second

type HealthSuite struct {
	suite.Suite
	log *logger.Logger
}

func TestHealthSuite(t *testing.T) {
	suite.Run(t, new(HealthSuite))
}

func (s *HealthSuite) SetupTest() {
	s.log = logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})
}

func (s *HealthSuite) TestStates() {
	tests := []struct {
		name          string
		setup         func(srv *Server)
		expectedReady int
	}{
		{name: "loading", setup: func(*Server) {}, expectedReady: http.StatusServiceUnavailable},
		{name: "started", setup: func(srv *Server) { srv.Ready() }, expectedReady: http.StatusOK},
		{name: "shutting down", expectedReady: http.StatusServiceUnavailable, setup: func(srv *Server) {
			srv.Ready()
			srv.NotReady()
		}},
		{name: "started after shutdown began", expectedReady: http.StatusServiceUnavailable, setup: func(srv *Server) {
			srv.NotReady()
			srv.Ready()
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			srv := newServer()
			tc.setup(srv)

			expected := map[string]int{
				LivePath:                 http.StatusOK,
				ReadyPath:                tc.expectedReady,
				ReadyPath + "?service=x": tc.expectedReady,
				"/healthz":               http.StatusNotFound,
			}
			for path, code := range expected {
				rec := httptest.NewRecorder()
				srv.http.Handler.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, http.NoBody))
				s.Equal(code, rec.Code, path)
			}
		})
	}
}

// An empty address turns the endpoints off; the nil Server is safe to use.
func (s *HealthSuite) TestDisabled() {
	srv, err := Start("", net.Listen, s.log, func(err error) { s.Fail("unexpected failure", err) })

	s.Require().NoError(err)
	s.Nil(srv)
	srv.Ready()
	srv.NotReady()
	s.NoError(srv.Close())
}

// brokenListener fails its first Accept.
type brokenListener struct {
	net.Listener
	err error
}

func (l brokenListener) Accept() (net.Conn, error) { return nil, l.err }

// A listener that stops working is reported; Close is not a failure.
func (s *HealthSuite) TestServeEnds() {
	errAccept := errors.New("accept failed")

	tests := []struct {
		name     string
		expected error
	}{
		{name: "listener failed", expected: errAccept},
		{name: "closed"},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			s.Require().NoError(err)

			srv := newServer()
			if tc.expected != nil {
				lis = brokenListener{Listener: lis, err: tc.expected}
			} else {
				s.Require().NoError(srv.Close())
			}

			var actual error
			done := make(chan struct{})
			go func() {
				defer close(done)
				srv.serve(lis, s.log, func(err error) { actual = err })
			}()

			select {
			case <-done:
			case <-time.After(failWait):
				s.FailNow("serve did not return")
			}

			s.ErrorIs(actual, tc.expected)
		})
	}
}

// pipeListener accepts conn once, then waits for Close.
type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
}

func (l pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l pipeListener) Close() error {
	close(l.closed)
	return nil
}

func (l pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

// A connection that stalls, or has nothing more to ask, is closed.
func (s *HealthSuite) TestStalledConnections() {
	tests := []struct {
		name     string
		request  string
		expected time.Duration
	}{
		{name: "headers never finished", request: "GET /readyz HTTP/1.1\r\n", expected: readTimeout},
		{name: "body never sent", expected: readTimeout, request: "POST /readyz HTTP/1.1\r\nHost: x\r\n" +
			"X-HTTP-Method-Override: GET\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 9\r\n\r\n"},
		{name: "idle after a request", request: "GET /livez HTTP/1.1\r\nHost: x\r\n\r\n", expected: idleTimeout},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			synctest.Test(s.T(), func(*testing.T) {
				client, conn := net.Pipe()
				lis := pipeListener{conns: make(chan net.Conn, 1), closed: make(chan struct{})}
				lis.conns <- conn

				srv := newServer()
				go srv.serve(lis, s.log, func(err error) { s.Fail("unexpected failure", err) })
				defer func() { s.NoError(srv.Close()) }()

				// Far past every limit, so a connection left open fails the test.
				s.Require().NoError(client.SetDeadline(time.Now().Add(time.Hour)))
				began := time.Now()
				_, err := io.WriteString(client, tc.request)
				s.Require().NoError(err)
				_, err = io.Copy(io.Discard, client)

				s.NoError(err)
				s.InDelta(tc.expected.Seconds(), time.Since(began).Seconds(), 1)
			})
		})
	}
}

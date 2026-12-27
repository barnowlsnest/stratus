// Package health serves the liveness and readiness of the process over HTTP,
// for probes inside the cluster. The status is kept by gRPC's own health
// service, and grpc-gateway turns it into HTTP responses.
package health

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	grpchealth "google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	// LivePath answers 200 for as long as the process serves it.
	LivePath = "/livez"
	// ReadyPath answers 200 between Ready and NotReady, and 503 otherwise.
	ReadyPath = "/readyz"

	// The port has no auth, so no connection may hold a file descriptor for
	// long: the WAL needs them too.
	readTimeout  = 5 * time.Second
	writeTimeout = 5 * time.Second
	idleTimeout  = time.Minute
)

// Server serves LivePath and ReadyPath, without auth or TLS. A nil Server is a
// disabled one: its methods do nothing.
type Server struct {
	http *http.Server
	// ready is a health service of its own, apart from the one behind LivePath,
	// because its Shutdown makes every status it holds NOT_SERVING.
	ready *grpchealth.Server
}

// Listen opens the listener Start serves on, as net.Listen does.
type Listen func(network, addr string) (net.Listener, error)

// Start listens on addr and serves until Close; it returns nil for an empty
// addr. When serving ends any other way, fail is called with the error.
func Start(addr string, listen Listen, log *logger.Logger, fail func(error)) (*Server, error) {
	if addr == "" {
		return nil, nil
	}

	lis, err := listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("health: listen: %w", err)
	}

	s := newServer()
	go s.serve(lis, log, fail)

	return s, nil
}

func newServer() *Server {
	ready := grpchealth.NewServer()
	ready.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)

	return &Server{
		ready: ready,
		http: &http.Server{
			Handler: runtime.NewServeMux(
				runtime.WithHealthEndpointAt(localClient{srv: grpchealth.NewServer()}, LivePath),
				runtime.WithHealthEndpointAt(localClient{srv: ready}, ReadyPath),
			),
			ReadTimeout:  readTimeout,
			WriteTimeout: writeTimeout,
			IdleTimeout:  idleTimeout,
		},
	}
}

func (s *Server) serve(lis net.Listener, log *logger.Logger, fail func(error)) {
	log.Info("health: serving", logger.StringField("addr", lis.Addr().String()))

	if err := s.http.Serve(lis); !errors.Is(err, http.ErrServerClosed) {
		fail(fmt.Errorf("health: serve: %w", err))
	}
}

// Ready makes ReadyPath answer 200, unless NotReady was called before.
func (s *Server) Ready() {
	if s != nil {
		s.ready.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	}
}

// NotReady makes ReadyPath answer 503 from now on: a later Ready changes nothing.
func (s *Server) NotReady() {
	if s != nil {
		s.ready.Shutdown()
	}
}

// Close closes the listener and every connection at once.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}

	return s.http.Close()
}

// localClient lets the gateway check srv in this process, so the endpoints
// answer while the gRPC port is not served yet, and need no token or TLS there.
type localClient struct {
	healthpb.HealthClient
	srv *grpchealth.Server
}

// Check ignores the service the request names: each path has one status.
func (c localClient) Check(
	ctx context.Context, _ *healthpb.HealthCheckRequest, _ ...grpc.CallOption,
) (*healthpb.HealthCheckResponse, error) {
	return c.srv.Check(ctx, &healthpb.HealthCheckRequest{})
}

package main

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/app/config"
	"github.com/barnowlsnest/stratus/cmd/app/server"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

const grpcTestToken = "s3cret"

// panickingStream panics in GetStreamInfo and when a ReadOffset starts.
type panickingStream struct {
	server.Stream
}

func (panickingStream) Info() stream.Info { panic("info boom") }

func (panickingStream) Watch() (wake <-chan struct{}, stop func()) { panic("watch boom") }

// acceptingStream accepts every Add without storing it.
type acceptingStream struct {
	server.Stream
}

func (acceptingStream) Add(context.Context, []*storage.Record) (stream.AddResult, error) {
	return stream.AddResult{}, nil
}

type GRPCServerSuite struct {
	suite.Suite
}

func TestGRPCServerSuite(t *testing.T) {
	suite.Run(t, new(GRPCServerSuite))
}

// The server newGRPCServer builds recovers a handler's panic as INTERNAL,
// with and without an auth token, and still checks the token first.
func (s *GRPCServerSuite) TestRecoversPanics() {
	tests := []struct {
		name         string
		configured   string
		sent         string
		expectedCode codes.Code
	}{
		{name: "auth disabled", expectedCode: codes.Internal},
		{name: "valid token", configured: grpcTestToken, sent: grpcTestToken, expectedCode: codes.Internal},
		{name: "missing token", configured: grpcTestToken, expectedCode: codes.Unauthenticated},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.serve(&config.Config{
				AuthToken: tc.configured, MaxConcurrentStreams: 16, GRPCMaxRecvMsgSize: config.DefaultGRPCMaxRecvMsgSize,
			}, panickingStream{})

			ctx := context.Background()
			if tc.sent != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tc.sent)
			}

			_, err := client.GetStreamInfo(ctx, &emptypb.Empty{})
			s.Equal(tc.expectedCode, status.Code(err))

			tail, err := client.ReadOffset(ctx, &stratusv1.ReadOffsetRequest{StartId: 1, MaxRecords: 10})
			s.Require().NoError(err)
			_, err = tail.Recv()
			s.NotErrorIs(err, io.EOF)
			s.Equal(tc.expectedCode, status.Code(err))
		})
	}
}

// The server newGRPCServer builds refuses an Add over grpc_max_recv_msg_size
// with RESOURCE_EXHAUSTED before it reaches the handler, and accepts one under
// it, also past gRPC's 4 MiB default.
func (s *GRPCServerSuite) TestMaxRecvMsgSize() {
	tests := []struct {
		name         string
		limit        int
		recordSize   int
		expectedCode codes.Code
	}{
		{name: "raised limit accepts a record over 4 MiB", limit: 8 << 20, recordSize: 5 << 20, expectedCode: codes.OK},
		{name: "a request over the raised limit", limit: 6 << 20, recordSize: 7 << 20, expectedCode: codes.ResourceExhausted},
		{name: "default limit refuses a 4 MiB record", limit: config.DefaultGRPCMaxRecvMsgSize, recordSize: 4 << 20,
			expectedCode: codes.ResourceExhausted},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.serve(&config.Config{MaxConcurrentStreams: 16, GRPCMaxRecvMsgSize: tc.limit}, acceptingStream{})

			_, err := client.Add(context.Background(), &stratusv1.AddRequest{
				Records: []*stratusv1.InputRecord{{DedupKey: 1, RawData: make([]byte, tc.recordSize)}},
			})
			s.Equal(tc.expectedCode, status.Code(err), err)
		})
	}
}

// The recovery interceptor runs before every other one, so a panic in the auth
// check fails only that RPC; the auth check still runs when a token is set.
func (s *GRPCServerSuite) TestRecoveryRunsFirst() {
	tests := []struct {
		name         string
		token        string
		ctx          context.Context
		expectedCode codes.Code
	}{
		// With no auth check, the handler panics.
		{name: "auth disabled", ctx: context.Background(), expectedCode: codes.Internal},
		// The auth check panics reading the token from the context.
		{name: "auth check panics", token: grpcTestToken, ctx: panickingCtx{context.Background()}, expectedCode: codes.Internal},
		{name: "missing token", token: grpcTestToken, ctx: context.Background(), expectedCode: codes.Unauthenticated},
	}

	quiet := logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})
	for _, tc := range tests {
		s.Run(tc.name, func() {
			unary, streaming := serverInterceptors(tc.token, quiet)

			// Each interceptor calls the next one, the last calls a handler that panics.
			var callUnary func(i int) error
			callUnary = func(i int) error {
				if i == len(unary) {
					panic("handler boom")
				}
				_, err := unary[i](tc.ctx, nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
					return nil, callUnary(i + 1)
				})

				return err
			}
			s.Equal(tc.expectedCode, status.Code(callUnary(0)))

			var callStream func(i int) error
			callStream = func(i int) error {
				if i == len(streaming) {
					panic("handler boom")
				}

				return streaming[i](nil, &ctxServerStream{ctx: tc.ctx}, &grpc.StreamServerInfo{},
					func(any, grpc.ServerStream) error { return callStream(i + 1) })
			}
			s.Equal(tc.expectedCode, status.Code(callStream(0)))
		})
	}
}

// panickingCtx panics when a value is read from it, as the auth check does.
type panickingCtx struct {
	context.Context
}

func (panickingCtx) Value(any) any { panic("ctx boom") }

// ctxServerStream is a grpc.ServerStream that only has a context.
type ctxServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (c *ctxServerStream) Context() context.Context { return c.ctx }

// serve starts newGRPCServer(cfg) with str over bufconn.
func (s *GRPCServerSuite) serve(cfg *config.Config, str server.Stream) stratusv1.StreamServiceClient {
	s.T().Helper()

	return stratusv1.NewStreamServiceClient(s.serveConn(cfg, str))
}

// serveConn starts newGRPCServer(cfg) with str over bufconn and returns a
// connection to it, dialed with opts as well.
func (s *GRPCServerSuite) serveConn(cfg *config.Config, str server.Stream, opts ...grpc.DialOption) *grpc.ClientConn {
	s.T().Helper()

	quiet := logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})
	grpcServer, err := newGRPCServer(cfg, quiet)
	s.Require().NoError(err)
	stratusv1.RegisterStreamServiceServer(grpcServer, server.New(str))

	lis := bufconn.Listen(1 << 20)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = grpcServer.Serve(lis)
	}()

	dialOpts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	}, opts...)
	conn, err := grpc.NewClient("passthrough:///bufnet", dialOpts...)
	s.Require().NoError(err)

	s.T().Cleanup(func() {
		_ = conn.Close()
		grpcServer.Stop()
		<-served
	})

	return conn
}

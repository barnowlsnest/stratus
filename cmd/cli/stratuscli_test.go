package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// largeRecordServer answers ReadRange with one record of size bytes.
type largeRecordServer struct {
	pb.UnimplementedStreamServiceServer
	size int
}

func (f *largeRecordServer) ReadRange(context.Context, *pb.ReadRangeRequest) (*pb.ReadResponse, error) {
	return &pb.ReadResponse{Records: []*pb.OutputRecord{{Id: 1, RawData: make([]byte, f.size)}}}, nil
}

type DialOptionsSuite struct {
	suite.Suite
}

func TestDialOptionsSuite(t *testing.T) {
	suite.Run(t, new(DialOptionsSuite))
}

// dial starts srv over bufconn and dials it with dialOptions(opts).
func (s *DialOptionsSuite) dial(srv pb.StreamServiceServer, opts *options.Options) *stratusv1.Client {
	s.T().Helper()

	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	pb.RegisterStreamServiceServer(grpcServer, srv)

	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = grpcServer.Serve(lis)
	}()

	dialOpts, err := dialOptions(opts)
	s.Require().NoError(err)
	dialOpts = append(dialOpts,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))

	client, err := stratusv1.Dial("passthrough:///bufnet", dialOpts...)
	s.Require().NoError(err)

	s.T().Cleanup(func() {
		_ = client.Close()
		grpcServer.Stop()
		<-served
	})

	return client
}

// --max_recv_msg_size reaches the client: raised, it reads a record over
// gRPC's 4 MiB default; at its 4 MiB default the read fails with
// RESOURCE_EXHAUSTED.
func (s *DialOptionsSuite) TestMaxRecvMsgSize() {
	tests := []struct {
		name         string
		limit        int
		expectedRecs int
		expectedCode codes.Code
	}{
		{name: "raised", limit: 8 << 20, expectedRecs: 1, expectedCode: codes.OK},
		{name: "default", limit: 4 << 20, expectedCode: codes.ResourceExhausted},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.dial(&largeRecordServer{size: 5 << 20}, &options.Options{MaxRecvMsgSize: tc.limit})

			records, err := client.ReadRange(context.Background(), 1, 1, time.Minute)
			s.Equal(tc.expectedCode, status.Code(err), err)
			s.Len(records, tc.expectedRecs)
		})
	}
}

// A --max_recv_msg_size of zero or less is refused before dialing.
func (s *DialOptionsSuite) TestMaxRecvMsgSizeRefusesNonPositive() {
	for _, limit := range []int{0, -1} {
		_, err := dialOptions(&options.Options{MaxRecvMsgSize: limit})
		s.ErrorIs(err, stratusv1.ErrInvalidMaxRecvMsgSize, limit)
	}
}

package commands

import (
	"context"
	"math"
	"net"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// lastServer keeps the last request it got.
type lastServer struct {
	pb.UnimplementedStreamServiceServer
	req proto.Message
}

func (f *lastServer) Add(_ context.Context, req *pb.AddRequest) (*pb.AddResponse, error) {
	f.req = req
	return &pb.AddResponse{}, nil
}

func (f *lastServer) ReadRange(_ context.Context, req *pb.ReadRangeRequest) (*pb.ReadResponse, error) {
	f.req = req
	return &pb.ReadResponse{}, nil
}

func (f *lastServer) ReadOffset(req *pb.ReadOffsetRequest, _ grpc.ServerStreamingServer[pb.ReadResponse]) error {
	f.req = req
	return nil
}

func (f *lastServer) Delete(_ context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	f.req = req
	return &pb.DeleteResponse{}, nil
}

type FlagsSuite struct {
	suite.Suite
}

func TestFlagsSuite(t *testing.T) {
	suite.Run(t, new(FlagsSuite))
}

// Each command sends what its short and long flags hold, up to the largest
// uint64, with its default timeout, and refuses a missing or bad one without
// calling the server.
func (s *FlagsSuite) TestFlags() {
	const largest = "18446744073709551615"
	fiveSeconds := durationpb.New(5 * time.Second)

	tests := []struct {
		name        string
		make        func(*stratusv1.Client) (*cobra.Command, error)
		args        []string
		expected    proto.Message
		expectedErr string
	}{
		{name: "add", make: NewAdd, args: []string{"-k", largest, "-d", "a"},
			expected: &pb.AddRequest{Records: []*pb.InputRecord{{DedupKey: math.MaxUint64, RawData: []byte("a")}}}},
		{name: "get", make: NewGet, args: []string{"-s", "1", "-e", largest},
			expected: &pb.ReadRangeRequest{StartId: 1, EndId: math.MaxUint64, Timeout: fiveSeconds}},
		{name: "get, long flags", make: NewGet, args: []string{"--start-id", "1", "--end-id", "2", "--read-timeout", "1s"},
			expected: &pb.ReadRangeRequest{StartId: 1, EndId: 2, Timeout: durationpb.New(time.Second)}},
		{name: "offset", make: NewOffset, args: []string{"-s", "3", "-m", largest},
			expected: &pb.ReadOffsetRequest{StartId: 3, MaxRecords: math.MaxUint64, Timeout: fiveSeconds}},
		{name: "delete", make: NewDelete, args: []string{"-e", "4", "-t", "orders"},
			expected: &pb.DeleteRequest{EndId: 4, Topic: "orders"}},
		{name: "add without data", make: NewAdd, args: []string{"-k", "1"}, expectedErr: "data"},
		{name: "add with bad key", make: NewAdd, args: []string{"-k", "x", "-d", "a"},
			expectedErr: `invalid --key "x": must be a non-negative integer`},
		{name: "addfile without file", make: NewAddFile, expectedErr: "input-file"},
		{name: "get without end", make: NewGet, args: []string{"-s", "1"}, expectedErr: "end-id"},
		{name: "offset without max", make: NewOffset, args: []string{"-s", "1"}, expectedErr: "max-records"},
		{name: "delete without end", make: NewDelete, expectedErr: "end-id"},
		{name: "delete with negative end", make: NewDelete, args: []string{"-e", "-1"},
			expectedErr: `invalid --end-id "-1": must be a non-negative integer`},
	}

	srv := &lastServer{}
	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	pb.RegisterStreamServiceServer(grpcServer, srv)
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()
	client, err := stratusv1.Dial("passthrough:///bufnet", stratusv1.WithInsecure(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)
	defer func() { _ = client.Close() }()

	for _, tc := range tests {
		s.Run(tc.name, func() {
			srv.req = nil
			cmd, err := tc.make(client)
			s.Require().NoError(err)
			cmd.SilenceErrors, cmd.SilenceUsage = true, true
			cmd.SetArgs(append([]string{}, tc.args...))

			err = cmd.ExecuteContext(context.Background())
			if tc.expectedErr != "" {
				s.Require().ErrorContains(err, tc.expectedErr)
				s.Nil(srv.req)

				return
			}
			s.Require().NoError(err)
			s.True(proto.Equal(tc.expected, srv.req), "expected %v, got %v", tc.expected, srv.req)
		})
	}
}

package commands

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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// groupServer keeps the requests it got. Its ReadGroup sends the records 1 and
// 2, then ends with ABORTED.
type groupServer struct {
	pb.UnimplementedStreamServiceServer
	requests []proto.Message
	ackErr   error
}

func (f *groupServer) ReadGroup(req *pb.ReadGroupRequest, str grpc.ServerStreamingServer[pb.ReadResponse]) error {
	f.requests = append(f.requests, req)
	if err := str.Send(&pb.ReadResponse{Records: []*pb.OutputRecord{{Id: 1}, {Id: 2}}}); err != nil {
		return err
	}

	return status.Error(codes.Aborted, "ack timeout passed")
}

func (f *groupServer) AckGroup(_ context.Context, req *pb.AckGroupRequest) (*pb.AckGroupResponse, error) {
	f.requests = append(f.requests, req)
	return &pb.AckGroupResponse{}, f.ackErr
}

func (f *groupServer) NackGroup(_ context.Context, req *pb.NackGroupRequest) (*pb.NackGroupResponse, error) {
	f.requests = append(f.requests, req)
	return &pb.NackGroupResponse{}, nil
}

func (f *groupServer) SetGroupPosition(_ context.Context, req *pb.SetGroupPositionRequest) (*pb.SetGroupPositionResponse, error) {
	f.requests = append(f.requests, req)
	return &pb.SetGroupPositionResponse{}, nil
}

func (f *groupServer) DeleteGroup(_ context.Context, req *pb.DeleteGroupRequest) (*pb.DeleteGroupResponse, error) {
	f.requests = append(f.requests, req)
	return &pb.DeleteGroupResponse{}, nil
}

func (f *groupServer) ListTopics(_ context.Context, req *pb.ListTopicsRequest) (*pb.ListTopicsResponse, error) {
	f.requests = append(f.requests, req)
	return &pb.ListTopicsResponse{Topics: []string{""}}, nil
}

type GroupSuite struct {
	suite.Suite
}

func TestGroupSuite(t *testing.T) {
	suite.Run(t, new(GroupSuite))
}

func (s *GroupSuite) serve(srv pb.StreamServiceServer) *stratusv1.Client {
	s.T().Helper()

	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	pb.RegisterStreamServiceServer(grpcServer, srv)
	go func() { _ = grpcServer.Serve(lis) }()
	client, err := stratusv1.Dial("passthrough:///bufnet", stratusv1.WithInsecure(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)
	s.T().Cleanup(func() {
		_ = client.Close()
		grpcServer.Stop()
	})

	return client
}

// Each group command sends what its flags hold and refuses a missing or bad one
// without calling the server. A read acks each record only with --ack, stops at
// a failed ack, and fails with what the server ended it with.
func (s *GroupSuite) TestGroup() {
	read := &pb.ReadGroupRequest{Group: "g", MaxUnacked: 5, AckTimeout: durationpb.New(30 * time.Second)}
	readFrom := &pb.ReadGroupRequest{Group: "g", StartId: 7, MaxUnacked: 5, AckTimeout: durationpb.New(30 * time.Second)}
	ack := func(ids ...uint64) proto.Message { return &pb.AckGroupRequest{Group: "g", Ids: ids} }
	readArgs := []string{"read", "-g", "g", "-m", "5", "--ack-timeout", "30s"}

	tests := []struct {
		name        string
		args        []string
		ackErr      error
		expected    []proto.Message
		expectedErr string
	}{
		{name: "read", args: readArgs, expected: []proto.Message{read}, expectedErr: "ack timeout passed"},
		{name: "read from", args: append(readArgs[:len(readArgs):len(readArgs)], "-s", "7"), expected: []proto.Message{readFrom},
			expectedErr: "ack timeout passed"},
		{name: "read and ack", args: append(readArgs[:len(readArgs):len(readArgs)], "--ack"), expected: []proto.Message{read, ack(1), ack(2)},
			expectedErr: "ack timeout passed"},
		{name: "failed ack", args: append(readArgs[:len(readArgs):len(readArgs)], "--ack"), ackErr: status.Error(codes.Internal, "disk"),
			expected: []proto.Message{read, ack(1)}, expectedErr: "disk"},
		{name: "ack", args: []string{"ack", "-g", "g", "-i", "1, 3"}, expected: []proto.Message{ack(1, 3)}},
		{name: "nack", args: []string{"nack", "-g", "g", "-i", "3"},
			expected: []proto.Message{&pb.NackGroupRequest{Group: "g", Ids: []uint64{3}, Delay: durationpb.New(0)}}},
		{name: "nack with delay", args: []string{"nack", "-g", "g", "-i", "3", "--delay", "1m"},
			expected: []proto.Message{&pb.NackGroupRequest{Group: "g", Ids: []uint64{3}, Delay: durationpb.New(time.Minute)}}},
		{name: "set", args: []string{"set", "-g", "g", "-n", "9"}, expected: []proto.Message{&pb.SetGroupPositionRequest{Group: "g", NextId: 9}}},
		{name: "delete", args: []string{"delete", "-g", "g"}, expected: []proto.Message{&pb.DeleteGroupRequest{Group: "g"}}},
		{name: "bad id", args: []string{"ack", "-g", "g", "-i", "1,x"}, expectedErr: `invalid --ids "x"`},
		{name: "no ids", args: []string{"nack", "-g", "g"}, expectedErr: "ids"},
		{name: "no group", args: []string{"delete"}, expectedErr: "group"},
		{name: "no ack timeout", args: []string{"read", "-g", "g", "-m", "5"}, expectedErr: "ack-timeout"},
		{name: "no max unacked", args: []string{"read", "-g", "g", "--ack-timeout", "30s"}, expectedErr: "max-unacked"},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			srv := &groupServer{ackErr: tc.ackErr}
			cmd, err := NewGroup(s.serve(srv))
			s.Require().NoError(err)
			cmd.SilenceErrors, cmd.SilenceUsage = true, true
			cmd.SetArgs(tc.args)

			err = cmd.ExecuteContext(context.Background())
			if tc.expectedErr == "" {
				s.Require().NoError(err)
			} else {
				s.Require().ErrorContains(err, tc.expectedErr)
			}
			s.Require().Len(srv.requests, len(tc.expected))
			for i, expected := range tc.expected {
				s.True(proto.Equal(expected, srv.requests[i]), "expected %v, got %v", expected, srv.requests[i])
			}
		})
	}
}

func (s *GroupSuite) TestTopics() {
	srv := &groupServer{}
	cmd := NewTopics(s.serve(srv))
	cmd.SetArgs(nil)
	s.Require().NoError(cmd.ExecuteContext(context.Background()))
	s.Len(srv.requests, 1)

	cmd = NewTopics(s.serve(pb.UnimplementedStreamServiceServer{}))
	cmd.SilenceErrors, cmd.SilenceUsage = true, true
	cmd.SetArgs(nil)
	s.Equal(codes.Unimplemented, status.Code(cmd.ExecuteContext(context.Background())))
}

package commands

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type TopicSuite struct {
	suite.Suite
}

func TestTopicSuite(t *testing.T) {
	suite.Run(t, new(TopicSuite))
}

// topicOf returns the topic of the request a handler received.
func (s *TopicSuite) topicOf(str grpc.ServerStream) string {
	method, _ := grpc.MethodFromServerStream(str)
	var req interface {
		proto.Message
		GetTopic() string
	}
	switch method {
	case pb.StreamService_Add_FullMethodName:
		req = &pb.AddRequest{}
	case pb.StreamService_ReadRange_FullMethodName:
		req = &pb.ReadRangeRequest{}
	case pb.StreamService_ReadOffset_FullMethodName:
		req = &pb.ReadOffsetRequest{}
	case pb.StreamService_Delete_FullMethodName:
		req = &pb.DeleteRequest{}
	case pb.StreamService_FindByTime_FullMethodName:
		req = &pb.FindByTimeRequest{}
	case pb.StreamService_ReadGroup_FullMethodName:
		req = &pb.ReadGroupRequest{}
	case pb.StreamService_AckGroup_FullMethodName:
		req = &pb.AckGroupRequest{}
	case pb.StreamService_NackGroup_FullMethodName:
		req = &pb.NackGroupRequest{}
	case pb.StreamService_ListGroups_FullMethodName:
		req = &pb.ListGroupsRequest{}
	case pb.StreamService_SetGroupPosition_FullMethodName:
		req = &pb.SetGroupPositionRequest{}
	case pb.StreamService_DeleteGroup_FullMethodName:
		req = &pb.DeleteGroupRequest{}
	case pb.StreamService_GetStreamInfo_FullMethodName:
		req = &pb.GetStreamInfoRequest{}
	default:
		req = &pb.ReconcileCacheRequest{}
	}
	s.NoError(str.RecvMsg(req))

	return req.GetTopic()
}

// Every command sends its --topic; without the flag it sends none, whatever
// TOPIC holds.
func (s *TopicSuite) TestTopicFlag() {
	file := filepath.Join(s.T().TempDir(), "in.csv")
	s.Require().NoError(os.WriteFile(file, []byte("1,a\n"), 0o600))

	tests := []struct {
		name string
		make func(*stratusv1.Client) (*cobra.Command, error)
		args []string
	}{
		{name: "info", make: NewInfo},
		{name: "reconcile", make: NewReconcileCache},
		{name: "add", make: NewAdd, args: []string{"-k", "1", "-d", "a"}},
		{name: "addfile", make: NewAddFile, args: []string{"-f", file}},
		{name: "get", make: NewGet, args: []string{"-s", "1", "-e", "1"}},
		{name: "find", make: NewFind, args: []string{"--start-time", "2026-01-02T09:00:00Z"}},
		{name: "delete", make: NewDelete, args: []string{"-e", "1"}},
		{name: "offset", make: NewOffset, args: []string{"-s", "1", "-m", "2"}},
		{name: "group read", make: NewGroup, args: []string{"read", "-g", "g", "-m", "1", "--ack-timeout", "1s"}},
		{name: "group ack", make: NewGroup, args: []string{"ack", "-g", "g", "-i", "1"}},
		{name: "group nack", make: NewGroup, args: []string{"nack", "-g", "g", "-i", "1"}},
		{name: "group list", make: NewGroup, args: []string{"list"}},
		{name: "group set", make: NewGroup, args: []string{"set", "-g", "g", "-n", "1"}},
		{name: "group delete", make: NewGroup, args: []string{"delete", "-g", "g"}},
	}

	// The server answers every call with the topic it got, as an error.
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, str grpc.ServerStream) error {
		return status.Error(codes.Aborted, s.topicOf(str))
	}))
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	client, err := stratusv1.Dial("passthrough:///bufnet", stratusv1.WithInsecure(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)
	defer func() { _ = client.Close() }()

	for _, tc := range tests {
		s.Run(tc.name, func() {
			for _, source := range []struct{ flag, env, expected string }{
				{},
				{flag: "orders", expected: "orders"},
				{env: "env"},
				{flag: "orders", env: "env", expected: "orders"},
			} {
				s.T().Setenv("TOPIC", source.env)
				expected := source.expected
				cmd, err := tc.make(client)
				s.Require().NoError(err)
				cmd.SilenceErrors, cmd.SilenceUsage = true, true
				args := append([]string{}, tc.args...)
				if source.flag != "" {
					args = append(args, "--topic", source.flag)
				}
				cmd.SetArgs(args)

				actual := status.Convert(cmd.ExecuteContext(context.Background()))
				s.Equal(codes.Aborted, actual.Code(), actual.Message())
				s.Equal(expected, actual.Message())
			}
		})
	}
}

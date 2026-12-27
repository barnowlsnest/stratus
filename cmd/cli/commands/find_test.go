package commands

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// findServer keeps the last FindByTime request.
type findServer struct {
	pb.UnimplementedStreamServiceServer
	req *pb.FindByTimeRequest
}

func (f *findServer) FindByTime(_ context.Context, req *pb.FindByTimeRequest) (*pb.FindByTimeResponse, error) {
	f.req = req
	return &pb.FindByTimeResponse{Records: []*pb.TimedRecord{{Id: 1}}, NextToken: "next"}, nil
}

type FindSuite struct {
	suite.Suite
}

func TestFindSuite(t *testing.T) {
	suite.Run(t, new(FindSuite))
}

// The find command sends its times and token, and refuses a missing or bad time
// without calling the server.
func (s *FindSuite) TestFind() {
	const nine = "2026-01-02T09:00:00Z"
	nineAt := time.Date(2026, 1, 2, 9, 0, 0, 0, time.UTC)

	tests := []struct {
		name          string
		args          []string
		expectedErr   string
		expectedEnd   time.Time
		expectedToken string
	}{
		{name: "since start", args: []string{"--start-time", nine}},
		{name: "range in another zone", args: []string{"--start-time", nine, "--end-time", "2026-01-02T12:00:00.5+02:00"},
			expectedEnd: nineAt.Add(time.Hour + 500*time.Millisecond)},
		{name: "next page", args: []string{"--start-time", nine, "--page-token", "abc"}, expectedToken: "abc"},
		{name: "no start", expectedErr: "start"},
		{name: "bad start", args: []string{"--start-time", "9am"}, expectedErr: "invalid --start-time"},
		{name: "bad end", args: []string{"--start-time", nine, "--end-time", "10am"}, expectedErr: "invalid --end-time"},
	}

	srv := &findServer{}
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
			cmd, err := NewFind(client)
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
			s.True(srv.req.GetStart().AsTime().Equal(nineAt))
			s.Equal(tc.expectedToken, srv.req.GetToken())
			if tc.expectedEnd.IsZero() {
				s.Nil(srv.req.GetEnd())
			} else {
				s.True(srv.req.GetEnd().AsTime().Equal(tc.expectedEnd))
			}
		})
	}
}

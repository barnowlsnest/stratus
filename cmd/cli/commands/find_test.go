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

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// findServer keeps the last FindByTime request.
type findServer struct {
	pb.UnimplementedStreamServiceServer
	req *pb.FindByTimeRequest
	// left is the time the call had left, 0 without a deadline.
	left time.Duration
	// hang makes the server answer only once the call ends.
	hang bool
}

func (f *findServer) FindByTime(ctx context.Context, req *pb.FindByTimeRequest) (*pb.FindByTimeResponse, error) {
	f.req, f.left = req, 0
	if deadline, ok := ctx.Deadline(); ok {
		f.left = time.Until(deadline)
	}
	if f.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	return &pb.FindByTimeResponse{Records: []*pb.TimedRecord{{Id: 1}}, NextToken: "next"}, nil
}

type FindSuite struct {
	suite.Suite
}

func TestFindSuite(t *testing.T) {
	suite.Run(t, new(FindSuite))
}

// serve starts srv over an in-memory connection and returns a client of it.
func (s *FindSuite) serve(srv *findServer) *stratusv1.Client {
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
		{name: "next page from a duration", args: []string{"--start-time", "1h", "--page-token", "abc"},
			expectedErr: `invalid --start-time "1h": with --page-token use the start_time printed with the token`},
		{name: "next page to a time of today", args: []string{"--start-time", nine, "--end-time", "09:00", "--page-token", "abc"},
			expectedErr: `invalid --end-time "09:00": with --page-token use the end_time printed with the token`},
		{name: "bad start", args: []string{"--start-time", "9am"},
			expectedErr: `invalid --start-time "9am": ` + options.ErrTimeFormat.Error()},
		{name: "bad end", args: []string{"--start-time", nine, "--end-time", "10am"},
			expectedErr: `invalid --end-time "10am": ` + options.ErrTimeFormat.Error()},
	}

	srv := &findServer{}
	client := s.serve(srv)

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

// The find command gives up after --read-timeout, 5s by default; 0 has no limit.
func (s *FindSuite) TestFindTimeout() {
	tests := []struct {
		name         string
		args         []string
		hang         bool
		expectedLeft time.Duration
		expectedCode codes.Code
	}{
		{name: "default", expectedLeft: 5 * time.Second},
		{name: "one minute", args: []string{"--read-timeout", "1m"}, expectedLeft: time.Minute},
		{name: "no limit", args: []string{"--read-timeout", "0"}},
		{name: "server does not answer", args: []string{"--read-timeout", "50ms"}, hang: true, expectedCode: codes.DeadlineExceeded},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			srv := &findServer{hang: tc.hang}
			cmd, err := NewFind(s.serve(srv))
			s.Require().NoError(err)
			cmd.SilenceErrors, cmd.SilenceUsage = true, true
			cmd.SetArgs(append([]string{"--start-time", "2026-01-02T09:00:00Z"}, tc.args...))

			// Without the command's own limit the call ends as CANCELED instead.
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			defer time.AfterFunc(5*time.Second, cancel).Stop()

			s.Equal(tc.expectedCode, status.Code(cmd.ExecuteContext(ctx)))
			if !tc.hang {
				s.InDelta(tc.expectedLeft, srv.left, float64(3*time.Second))
			}
		})
	}
}

// The find command takes the short times too.
func (s *FindSuite) TestFindShortTime() {
	srv := &findServer{}
	cmd, err := NewFind(s.serve(srv))
	s.Require().NoError(err)
	cmd.SetArgs([]string{"--start-time", "1h", "--end-time", "30m"})

	s.Require().NoError(cmd.ExecuteContext(context.Background()))
	s.WithinDuration(time.Now().Add(-time.Hour), srv.req.GetStart().AsTime(), time.Minute)
	s.WithinDuration(time.Now().Add(-30*time.Minute), srv.req.GetEnd().AsTime(), time.Minute)
}

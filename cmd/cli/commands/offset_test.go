package commands

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// endServer ends every ReadOffset at once with end.
type endServer struct {
	pb.UnimplementedStreamServiceServer
	end error
}

func (f *endServer) ReadOffset(*pb.ReadOffsetRequest, grpc.ServerStreamingServer[pb.ReadResponse]) error {
	return f.end
}

type OffsetSuite struct {
	suite.Suite
}

func TestOffsetSuite(t *testing.T) {
	suite.Run(t, new(OffsetSuite))
}

// The offset command fails with the error the server ended the read with, so
// the CLI exits non-zero when the server shuts down. It used to return nil.
func (s *OffsetSuite) TestOffsetReturnsReadError() {
	tests := []struct {
		name         string
		end          error
		expectedCode codes.Code
	}{
		{name: "ended normally", end: nil, expectedCode: codes.OK},
		{name: "server shut down", end: status.Error(codes.Unavailable, "shutting down"), expectedCode: codes.Unavailable},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			lis := bufconn.Listen(1 << 20)
			grpcServer := grpc.NewServer()
			pb.RegisterStreamServiceServer(grpcServer, &endServer{end: tc.end})
			go func() { _ = grpcServer.Serve(lis) }()
			defer grpcServer.Stop()

			client, err := stratusv1.Dial("passthrough:///bufnet", stratusv1.WithInsecure(),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
			s.Require().NoError(err)
			defer func() { _ = client.Close() }()

			cmd, err := NewOffset(client)
			s.Require().NoError(err)
			cmd.SetArgs([]string{"--start-id", "1", "--max-records", "10"})

			actual := cmd.ExecuteContext(context.Background())
			if tc.expectedCode == codes.OK {
				s.NoError(actual)
				return
			}
			s.Equal(tc.expectedCode, status.Code(actual))
		})
	}
}

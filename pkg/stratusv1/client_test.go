package stratusv1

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
)

// tailWait bounds how long a test waits for a read to end.
const tailWait = 5 * time.Second

// endingServer sends ids in one message to every ReadOffset, then ends the
// read with end.
type endingServer struct {
	pb.UnimplementedStreamServiceServer
	ids []uint64
	end error
}

func (f *endingServer) ReadOffset(_ *pb.ReadOffsetRequest, str grpc.ServerStreamingServer[pb.ReadResponse]) error {
	records := make([]*pb.OutputRecord, 0, len(f.ids))
	for _, id := range f.ids {
		records = append(records, &pb.OutputRecord{Id: id})
	}
	if err := str.Send(&pb.ReadResponse{Records: records}); err != nil {
		return err
	}

	return f.end
}

type ClientSuite struct {
	suite.Suite
}

func TestClientSuite(t *testing.T) {
	suite.Run(t, new(ClientSuite))
}

// serve starts srv over bufconn and returns a client connected to it.
func (s *ClientSuite) serve(srv pb.StreamServiceServer) *Client {
	s.T().Helper()

	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	pb.RegisterStreamServiceServer(grpcServer, srv)

	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = grpcServer.Serve(lis)
	}()

	client, err := Dial("passthrough:///bufnet", WithInsecure(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)

	s.T().Cleanup(func() {
		_ = client.Close()
		grpcServer.Stop()
		<-served
	})

	return client
}

// receive reads tail until Records is closed, or fails after tailWait.
func (s *ClientSuite) receive(tail *Tail) []uint64 {
	s.T().Helper()

	var ids []uint64
	deadline := time.After(tailWait)
	for {
		select {
		case r, ok := <-tail.Records():
			if !ok {
				return ids
			}
			ids = append(ids, r.ID)
		case <-deadline:
			s.FailNow("read did not end")
			return ids
		}
	}
}

// ReadOffsetTail delivers the records, then reports why the read ended: nil
// when the server ended it normally, its status otherwise. ReadOffset used to
// drop that error, so a caller could not tell a server shutdown from the
// read's timeout.
func (s *ClientSuite) TestReadOffsetTailErr() {
	tests := []struct {
		name         string
		end          error
		expectedCode codes.Code
	}{
		{name: "ended normally", end: nil, expectedCode: codes.OK},
		{name: "server shut down", end: status.Error(codes.Unavailable, "shutting down"), expectedCode: codes.Unavailable},
		{name: "out of range", end: status.Error(codes.OutOfRange, "out of bounds"), expectedCode: codes.OutOfRange},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.serve(&endingServer{ids: []uint64{1, 2, 3}, end: tc.end})

			tail, err := client.ReadOffsetTail(context.Background(), 1, 10, time.Minute)
			s.Require().NoError(err)

			s.Equal([]uint64{1, 2, 3}, s.receive(tail))
			actual := tail.Err()
			if tc.expectedCode == codes.OK {
				s.NoError(actual)
				return
			}
			s.Equal(tc.expectedCode, status.Code(actual))
		})
	}
}

// A read the caller cancels reports ctx's error.
func (s *ClientSuite) TestReadOffsetTailCanceled() {
	client := s.serve(&endingServer{ids: []uint64{1}, end: nil})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	tail, err := client.ReadOffsetTail(ctx, 1, 10, time.Minute)
	if err != nil {
		s.Equal(codes.Canceled, status.Code(err))
		return
	}

	s.receive(tail)
	s.Equal(codes.Canceled, status.Code(tail.Err()))
}

// ReadOffset still delivers the records and closes its channel when the read
// ends, whatever the reason.
func (s *ClientSuite) TestReadOffsetUnchanged() {
	client := s.serve(&endingServer{ids: []uint64{1, 2}, end: status.Error(codes.Unavailable, "shutting down")})

	ch, err := client.ReadOffset(context.Background(), 1, 10, time.Minute)
	s.Require().NoError(err)

	var actual []uint64
	deadline := time.After(tailWait)
	for done := false; !done; {
		select {
		case r, ok := <-ch:
			if !ok {
				done = true
				break
			}
			actual = append(actual, r.ID)
		case <-deadline:
			s.FailNow("read did not end")
		}
	}
	s.Equal([]uint64{1, 2}, actual)
}

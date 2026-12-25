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

// largeRecordServer answers ReadRange and ReadOffset with one record of size
// bytes.
type largeRecordServer struct {
	pb.UnimplementedStreamServiceServer
	size int
}

func (f *largeRecordServer) records() []*pb.OutputRecord {
	return []*pb.OutputRecord{{Id: 1, RawData: make([]byte, f.size)}}
}

func (f *largeRecordServer) ReadRange(context.Context, *pb.ReadRangeRequest) (*pb.ReadResponse, error) {
	return &pb.ReadResponse{Records: f.records()}, nil
}

func (f *largeRecordServer) ReadOffset(_ *pb.ReadOffsetRequest, str grpc.ServerStreamingServer[pb.ReadResponse]) error {
	return str.Send(&pb.ReadResponse{Records: f.records()})
}

type ClientSuite struct {
	suite.Suite
}

func TestClientSuite(t *testing.T) {
	suite.Run(t, new(ClientSuite))
}

// serve starts srv over bufconn and returns a client connected to it, dialed
// with opts as well.
func (s *ClientSuite) serve(srv pb.StreamServiceServer, opts ...grpc.DialOption) *Client {
	s.T().Helper()

	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	pb.RegisterStreamServiceServer(grpcServer, srv)

	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = grpcServer.Serve(lis)
	}()

	dialOpts := append([]grpc.DialOption{WithInsecure(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	}, opts...)
	client, err := Dial("passthrough:///bufnet", dialOpts...)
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

// ReadOffset delivers the records, then reports why the read ended: nil when
// the server ended it normally, its status otherwise. It used to drop that
// error, so a failed read looked like a shorter, successful one.
func (s *ClientSuite) TestReadOffsetErr() {
	tests := []struct {
		name         string
		end          error
		expectedCode codes.Code
	}{
		{name: "ended normally", end: nil, expectedCode: codes.OK},
		{name: "server shut down", end: status.Error(codes.Unavailable, "shutting down"), expectedCode: codes.Unavailable},
		{name: "out of range", end: status.Error(codes.OutOfRange, "out of bounds"), expectedCode: codes.OutOfRange},
		{name: "unauthenticated", end: status.Error(codes.Unauthenticated, "bad token"), expectedCode: codes.Unauthenticated},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.serve(&endingServer{ids: []uint64{1, 2, 3}, end: tc.end})

			tail, err := client.ReadOffset(context.Background(), 1, 10, time.Minute)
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
func (s *ClientSuite) TestReadOffsetCanceled() {
	client := s.serve(&endingServer{ids: []uint64{1}, end: nil})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	tail, err := client.ReadOffset(ctx, 1, 10, time.Minute)
	if err != nil {
		s.Equal(codes.Canceled, status.Code(err))
		return
	}

	s.receive(tail)
	s.Equal(codes.Canceled, status.Code(tail.Err()))
}

// A client dialed with WithMaxRecvMsgSize reads a record over gRPC's 4 MiB
// default through ReadRange and ReadOffset; a default client fails on it with
// RESOURCE_EXHAUSTED.
func (s *ClientSuite) TestMaxRecvMsgSize() {
	raised, err := WithMaxRecvMsgSize(8 << 20)
	s.Require().NoError(err)

	tests := []struct {
		name         string
		opts         []grpc.DialOption
		expectedRecs int
		expectedCode codes.Code
	}{
		{name: "raised limit", opts: []grpc.DialOption{raised}, expectedRecs: 1, expectedCode: codes.OK},
		{name: "default limit", expectedCode: codes.ResourceExhausted},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.serve(&largeRecordServer{size: 5 << 20}, tc.opts...)

			records, err := client.ReadRange(context.Background(), 1, 1, time.Minute)
			s.Equal(tc.expectedCode, status.Code(err), err)
			s.Len(records, tc.expectedRecs)

			tail, err := client.ReadOffset(context.Background(), 1, 10, time.Minute)
			s.Require().NoError(err)
			s.Len(s.receive(tail), tc.expectedRecs)
			s.Equal(tc.expectedCode, status.Code(tail.Err()), tail.Err())
		})
	}
}

// WithMaxRecvMsgSize refuses a size of zero or less, which would make every
// response fail.
func (s *ClientSuite) TestWithMaxRecvMsgSizeRefusesNonPositive() {
	for _, size := range []int{0, -1} {
		opt, err := WithMaxRecvMsgSize(size)
		s.ErrorIs(err, ErrInvalidMaxRecvMsgSize, size)
		s.Nil(opt, size)
	}
}

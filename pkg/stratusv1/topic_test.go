package stratusv1

import (
	"context"
	"time"

	"google.golang.org/grpc"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

// topicServer records the topic of every request.
type topicServer struct {
	pb.UnimplementedStreamServiceServer
	topics []string
}

func (f *topicServer) Add(_ context.Context, req *pb.AddRequest) (*pb.AddResponse, error) {
	f.topics = append(f.topics, req.GetTopic())
	return &pb.AddResponse{}, nil
}

func (f *topicServer) ReadRange(_ context.Context, req *pb.ReadRangeRequest) (*pb.ReadResponse, error) {
	f.topics = append(f.topics, req.GetTopic())
	return &pb.ReadResponse{}, nil
}

func (f *topicServer) ReadOffset(req *pb.ReadOffsetRequest, _ grpc.ServerStreamingServer[pb.ReadResponse]) error {
	f.topics = append(f.topics, req.GetTopic())
	return nil
}

func (f *topicServer) FindByTime(_ context.Context, req *pb.FindByTimeRequest) (*pb.FindByTimeResponse, error) {
	f.topics = append(f.topics, req.GetTopic())
	return &pb.FindByTimeResponse{}, nil
}

func (f *topicServer) Delete(_ context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	f.topics = append(f.topics, req.GetTopic())
	return &pb.DeleteResponse{}, nil
}

func (f *topicServer) GetStreamInfo(_ context.Context, req *pb.GetStreamInfoRequest) (*pb.GetStreamInfoResponse, error) {
	f.topics = append(f.topics, req.GetTopic())
	return &pb.GetStreamInfoResponse{}, nil
}

func (f *topicServer) ReconcileCache(_ context.Context, req *pb.ReconcileCacheRequest) (*pb.ReconcileCacheResponse, error) {
	f.topics = append(f.topics, req.GetTopic())
	return &pb.ReconcileCacheResponse{}, nil
}

// Every call sends the topic of WithTopic, and none without it.
func (s *ClientSuite) TestWithTopic() {
	tests := []struct {
		name     string
		opts     []CallOption
		expected string
	}{
		{name: "no option"},
		{name: "topic", opts: []CallOption{WithTopic("orders")}, expected: "orders"},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			srv := &topicServer{}
			client := s.serve(srv)
			ctx := context.Background()

			_, err := client.Add(ctx, nil, tc.opts...)
			s.Require().NoError(err)
			_, err = client.ReadRange(ctx, 1, 1, 0, tc.opts...)
			s.Require().NoError(err)
			tail, err := client.ReadOffset(ctx, 1, 1, 0, tc.opts...)
			s.Require().NoError(err)
			s.receive(tail)
			_, err = client.Delete(ctx, 1, tc.opts...)
			s.Require().NoError(err)
			_, err = client.FindByTime(ctx, time.Now(), time.Time{}, "", tc.opts...)
			s.Require().NoError(err)
			_, err = client.GetStreamInfo(ctx, tc.opts...)
			s.Require().NoError(err)
			_, err = client.ReconcileCache(ctx, tc.opts...)
			s.Require().NoError(err)

			e := tc.expected
			s.Equal([]string{e, e, e, e, e, e, e}, srv.topics)
		})
	}
}

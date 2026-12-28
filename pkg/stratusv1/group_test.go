package stratusv1

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

// groupServer keeps the last request and answers every call with err.
type groupServer struct {
	pb.UnimplementedStreamServiceServer
	request proto.Message
	err     error
}

func (f *groupServer) ListTopics(_ context.Context, req *pb.ListTopicsRequest) (*pb.ListTopicsResponse, error) {
	f.request = req
	return &pb.ListTopicsResponse{Topics: []string{"", "orders"}}, f.err
}

func (f *groupServer) ReadGroup(req *pb.ReadGroupRequest, str grpc.ServerStreamingServer[pb.ReadResponse]) error {
	f.request = req
	if err := str.Send(&pb.ReadResponse{Records: []*pb.OutputRecord{{Id: 4}, {Id: 5}}}); err != nil {
		return err
	}

	return f.err
}

func (f *groupServer) AckGroup(_ context.Context, req *pb.AckGroupRequest) (*pb.AckGroupResponse, error) {
	f.request = req
	return &pb.AckGroupResponse{}, f.err
}

func (f *groupServer) NackGroup(_ context.Context, req *pb.NackGroupRequest) (*pb.NackGroupResponse, error) {
	f.request = req
	return &pb.NackGroupResponse{}, f.err
}

func (f *groupServer) ListGroups(_ context.Context, req *pb.ListGroupsRequest) (*pb.ListGroupsResponse, error) {
	f.request = req
	return &pb.ListGroupsResponse{Groups: []*pb.GroupInfo{
		{Name: "a", Position: 1, Lag: 2, Held: 3, Delayed: 4, AckedAhead: 5, Members: 6, RemovedRecords: 7},
		{Name: "b"},
	}}, f.err
}

func (f *groupServer) SetGroupPosition(_ context.Context, req *pb.SetGroupPositionRequest) (*pb.SetGroupPositionResponse, error) {
	f.request = req
	return &pb.SetGroupPositionResponse{}, f.err
}

func (f *groupServer) DeleteGroup(_ context.Context, req *pb.DeleteGroupRequest) (*pb.DeleteGroupResponse, error) {
	f.request = req
	return &pb.DeleteGroupResponse{}, f.err
}

// Every group call sends what it was given and returns the server's error.
func (s *ClientSuite) TestGroupCalls() {
	const (
		topic = "orders"
		group = "workers"
	)
	ctx := context.Background()
	inTopic := WithTopic(topic)

	tests := []struct {
		name     string
		call     func(c *Client) error
		expected proto.Message
	}{
		{name: "ListTopics", expected: &pb.ListTopicsRequest{}, call: func(c *Client) error {
			_, err := c.ListTopics(ctx)
			return err
		}},
		{name: "ReadGroup",
			expected: &pb.ReadGroupRequest{
				Topic: topic, Group: group, StartId: 3, MaxUnacked: 10, AckTimeout: durationpb.New(time.Minute),
			},
			call: func(c *Client) error {
				tail, err := c.ReadGroup(ctx, group, 3, 10, time.Minute, inTopic)
				s.Require().NoError(err)
				s.Equal([]uint64{4, 5}, s.receive(tail))

				return tail.Err()
			}},
		{name: "AckGroup", expected: &pb.AckGroupRequest{Topic: topic, Group: group, Ids: []uint64{4, 5}}, call: func(c *Client) error {
			return c.AckGroup(ctx, group, []uint64{4, 5}, inTopic)
		}},
		{name: "NackGroup",
			expected: &pb.NackGroupRequest{Topic: topic, Group: group, Ids: []uint64{4}, Delay: durationpb.New(time.Second)},
			call:     func(c *Client) error { return c.NackGroup(ctx, group, []uint64{4}, time.Second, inTopic) }},
		// The server refuses it; sent as no delay, it would pass.
		{name: "NackGroup, negative delay",
			expected: &pb.NackGroupRequest{Topic: topic, Group: group, Ids: []uint64{4}, Delay: durationpb.New(-time.Second)},
			call:     func(c *Client) error { return c.NackGroup(ctx, group, []uint64{4}, -time.Second, inTopic) }},
		{name: "ListGroups", expected: &pb.ListGroupsRequest{Topic: topic}, call: func(c *Client) error {
			_, err := c.ListGroups(ctx, inTopic)
			return err
		}},
		{name: "SetGroupPosition", expected: &pb.SetGroupPositionRequest{Topic: topic, Group: group, NextId: 7}, call: func(c *Client) error {
			return c.SetGroupPosition(ctx, group, 7, inTopic)
		}},
		{name: "DeleteGroup", expected: &pb.DeleteGroupRequest{Topic: topic, Group: group}, call: func(c *Client) error {
			return c.DeleteGroup(ctx, group, inTopic)
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			srv := &groupServer{}
			s.Require().NoError(tc.call(s.serve(srv)))
			s.True(proto.Equal(tc.expected, srv.request), "sent %v", srv.request)

			failing := &groupServer{err: status.Error(codes.Aborted, "ack timeout passed")}
			s.Equal(codes.Aborted, status.Code(tc.call(s.serve(failing))))
		})
	}
}

func (s *ClientSuite) TestGroupLists() {
	client := s.serve(&groupServer{})

	topics, err := client.ListTopics(context.Background())
	s.Require().NoError(err)
	s.Equal([]string{"", "orders"}, topics)

	actual, err := client.ListGroups(context.Background())
	s.Require().NoError(err)
	s.Equal([]GroupInfo{
		{Name: "a", Position: 1, Lag: 2, Held: 3, Delayed: 4, AckedAhead: 5, Members: 6, RemovedRecords: 7},
		{Name: "b"},
	}, actual)
}

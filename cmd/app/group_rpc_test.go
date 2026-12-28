package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	stratusclient "github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// readGroup joins workersGroup of a topic. leave ends the call.
func (s *TopicsSuite) readGroup(
	client pb.StreamServiceClient, topic string, maxUnacked uint64,
) (records grpc.ServerStreamingClient[pb.ReadResponse], leave context.CancelFunc) {
	s.T().Helper()

	ctx, cancel := context.WithTimeout(context.Background(), stopWait)
	s.T().Cleanup(cancel)
	records, err := client.ReadGroup(ctx, &pb.ReadGroupRequest{
		Topic: topic, Group: workersGroup, MaxUnacked: maxUnacked, AckTimeout: durationpb.New(time.Hour),
	})
	s.Require().NoError(err)

	return records, cancel
}

// receive returns the IDs of the next count records.
func (s *TopicsSuite) receive(records grpc.ServerStreamingClient[pb.ReadResponse], count int) []uint64 {
	s.T().Helper()

	ids := make([]uint64, 0, count)
	for len(ids) < count {
		resp, err := records.Recv()
		s.Require().NoError(err)
		for _, r := range resp.GetRecords() {
			ids = append(ids, r.GetId())
		}
	}

	return ids
}

func (s *TopicsSuite) listGroup(client pb.StreamServiceClient, topic string) *pb.GroupInfo {
	s.T().Helper()

	resp, err := client.ListGroups(context.Background(), &pb.ListGroupsRequest{Topic: topic})
	s.Require().NoError(err)
	s.Require().Len(resp.GetGroups(), 1)

	return resp.GetGroups()[0]
}

// Two members share a topic's records. What one leaves behind goes to the
// other, acks survive a restart, and the same name on another topic is another
// group.
func (s *TopicsSuite) TestGroupRPCs() {
	ctx := context.Background()
	dir := s.T().TempDir()

	s.Run("first run", func() {
		_, _, conn := s.serve(dir, 1)
		client := pb.NewStreamServiceClient(conn)
		for _, topic := range []string{"", ordersTopic} {
			_, err := stratusclient.New(conn).Add(ctx, inputs(1, 2, 3), stratusclient.WithTopic(topic))
			s.Require().NoError(err)
		}

		first, leave := s.readGroup(client, ordersTopic, 2)
		s.Equal([]uint64{1, 2}, s.receive(first, 2))
		second, _ := s.readGroup(client, ordersTopic, 3)
		s.Equal([]uint64{3}, s.receive(second, 1))

		_, err := client.AckGroup(ctx, &pb.AckGroupRequest{Topic: ordersTopic, Group: workersGroup, Ids: []uint64{1, 3}})
		s.Require().NoError(err)
		leave()
		s.Equal([]uint64{2}, s.receive(second, 1))

		_, err = client.NackGroup(ctx, &pb.NackGroupRequest{Topic: ordersTopic, Group: workersGroup, Ids: []uint64{2}})
		s.Require().NoError(err)
		s.Equal([]uint64{2}, s.receive(second, 1))

		_, err = client.NackGroup(ctx, &pb.NackGroupRequest{
			Topic: ordersTopic, Group: workersGroup, Ids: []uint64{2}, Delay: durationpb.New(time.Hour),
		})
		s.Require().NoError(err)
		actual := s.listGroup(client, ordersTopic)
		s.Equal([4]uint64{1, 1, 1, 1}, [4]uint64{actual.GetPosition(), actual.GetLag(), actual.GetDelayed(), actual.GetMembers()},
			"position, lag, delayed and members")

		other, _ := s.readGroup(client, "", 1)
		s.Equal([]uint64{1}, s.receive(other, 1))
	})

	s.Run("second run", func() {
		_, _, conn := s.serve(dir, 1)
		client := pb.NewStreamServiceClient(conn)
		records, _ := s.readGroup(client, ordersTopic, 3)
		s.Equal([]uint64{2}, s.receive(records, 1))
	})
}

// A member far behind a Delete goes on with the first record left, and the
// group counts what it missed.
func (s *TopicsSuite) TestGroupAfterDelete() {
	ctx := context.Background()
	_, _, conn := s.serve(s.T().TempDir(), 0)
	client := pb.NewStreamServiceClient(conn)
	_, err := stratusclient.New(conn).Add(ctx, inputs(1, 2, 3, 4, 5, 6))
	s.Require().NoError(err)

	records, _ := s.readGroup(client, "", 2)
	s.Equal([]uint64{1, 2}, s.receive(records, 2))
	_, err = client.AckGroup(ctx, &pb.AckGroupRequest{Group: workersGroup, Ids: []uint64{2}})
	s.Require().NoError(err)
	s.Equal([]uint64{3}, s.receive(records, 1))

	_, err = client.Delete(ctx, &pb.DeleteRequest{EndId: 5})
	s.Require().NoError(err)
	s.Equal([]uint64{5, 6}, s.receive(records, 2))

	_, err = client.AckGroup(ctx, &pb.AckGroupRequest{Group: workersGroup, Ids: []uint64{6}})
	s.Require().NoError(err)
	actual := s.listGroup(client, "")
	s.Equal(workersGroup, actual.GetName())
	s.Equal([7]uint64{4, 1, 1, 0, 1, 1, 3}, [7]uint64{
		actual.GetPosition(), actual.GetLag(), actual.GetHeld(), actual.GetDelayed(), actual.GetAckedAhead(),
		actual.GetMembers(), actual.GetRemovedRecords(),
	}, "position, lag, held, delayed, acked ahead, members and removed records")
}

// Moving a group delivers its records again, and a deleted one starts anew.
func (s *TopicsSuite) TestGroupMoveAndDelete() {
	ctx := context.Background()
	_, _, conn := s.serve(s.T().TempDir(), 0)
	client := pb.NewStreamServiceClient(conn)
	_, err := stratusclient.New(conn).Add(ctx, inputs(1, 2, 3))
	s.Require().NoError(err)

	records, leave := s.readGroup(client, "", 3)
	s.Equal([]uint64{1, 2, 3}, s.receive(records, 3))
	_, err = client.AckGroup(ctx, &pb.AckGroupRequest{Group: workersGroup, Ids: []uint64{1, 2, 3}})
	s.Require().NoError(err)

	move := func() error {
		_, err := client.SetGroupPosition(ctx, &pb.SetGroupPositionRequest{Group: workersGroup, NextId: 3})
		return err
	}
	remove := func() error {
		_, err := client.DeleteGroup(ctx, &pb.DeleteGroupRequest{Group: workersGroup})
		return err
	}
	s.Equal(codes.FailedPrecondition, status.Code(move()))
	s.Equal(codes.FailedPrecondition, status.Code(remove()))

	leave()
	s.Require().Eventually(func() bool { return s.listGroup(client, "").GetMembers() == 0 }, stopWait, time.Millisecond)
	s.Require().NoError(move())
	records, leave = s.readGroup(client, "", 3)
	s.Equal([]uint64{3}, s.receive(records, 1))

	leave()
	s.Require().Eventually(func() bool { return remove() == nil }, stopWait, time.Millisecond)
	resp, err := client.ListGroups(ctx, &pb.ListGroupsRequest{})
	s.Require().NoError(err)
	s.Empty(resp.GetGroups())
}

// groupCalls is every group RPC on a topic and group, with valid arguments
// otherwise.
func groupCalls(client pb.StreamServiceClient) map[string]func(topic, group string) error {
	ctx := context.Background()

	return map[string]func(topic, group string) error{
		"ReadGroup": func(topic, group string) error {
			return readGroupError(client, &pb.ReadGroupRequest{Topic: topic, Group: group, MaxUnacked: 1, AckTimeout: durationpb.New(time.Hour)})
		},
		"AckGroup": func(topic, group string) error {
			_, err := client.AckGroup(ctx, &pb.AckGroupRequest{Topic: topic, Group: group, Ids: []uint64{1}})
			return err
		},
		"NackGroup": func(topic, group string) error {
			_, err := client.NackGroup(ctx, &pb.NackGroupRequest{Topic: topic, Group: group, Ids: []uint64{1}})
			return err
		},
		"SetGroupPosition": func(topic, group string) error {
			_, err := client.SetGroupPosition(ctx, &pb.SetGroupPositionRequest{Topic: topic, Group: group, NextId: 1})
			return err
		},
		"DeleteGroup": func(topic, group string) error {
			_, err := client.DeleteGroup(ctx, &pb.DeleteGroupRequest{Topic: topic, Group: group})
			return err
		},
		"ListGroups": func(topic, _ string) error {
			_, err := client.ListGroups(ctx, &pb.ListGroupsRequest{Topic: topic})
			return err
		},
	}
}

// readGroupError is what a ReadGroup expected to be refused ends with.
func readGroupError(client pb.StreamServiceClient, req *pb.ReadGroupRequest) error {
	ctx, cancel := context.WithTimeout(context.Background(), stopWait)
	defer cancel()

	records, err := client.ReadGroup(ctx, req)
	if err != nil {
		return err
	}
	_, err = records.Recv()

	return err
}

// Group RPCs refuse unknown topics and groups and bad names, and create no topic.
func (s *TopicsSuite) TestGroupRPCRefusals() {
	dir := s.T().TempDir()
	_, _, conn := s.serve(dir, 1)

	for name, call := range groupCalls(pb.NewStreamServiceClient(conn)) {
		s.Run(name, func() {
			s.Equal(codes.NotFound, status.Code(call(ordersTopic, workersGroup)))
			s.Equal(codes.InvalidArgument, status.Code(call(strings.Repeat("x", 128), workersGroup)))
			if name == "ListGroups" {
				return
			}
			s.Equal(codes.InvalidArgument, status.Code(call("", "")))
			s.Equal(codes.InvalidArgument, status.Code(call("", strings.Repeat("x", 128))))
			if name != "ReadGroup" {
				s.Equal(codes.NotFound, status.Code(call("", workersGroup)))
			}
		})
	}
	s.NoDirExists(filepath.Join(dir, "topics"))
	s.NoDirExists(filepath.Join(dir, "groups"))
}

// Bad arguments other than names, on a topic with one record where serve allows
// two groups.
func (s *TopicsSuite) TestGroupRPCArguments() {
	ctx := context.Background()
	_, _, conn := s.serve(s.T().TempDir(), 0)
	client := pb.NewStreamServiceClient(conn)
	_, err := stratusclient.New(conn).Add(ctx, inputs(1))
	s.Require().NoError(err)
	records, _ := s.readGroup(client, "", 1)
	s.receive(records, 1)

	hour := durationpb.New(time.Hour)
	ack := func(ids ...uint64) error {
		_, err := client.AckGroup(ctx, &pb.AckGroupRequest{Group: workersGroup, Ids: ids})
		return err
	}
	nack := func(delay time.Duration, ids ...uint64) error {
		_, err := client.NackGroup(ctx, &pb.NackGroupRequest{Group: workersGroup, Ids: ids, Delay: durationpb.New(delay)})
		return err
	}
	tests := []struct {
		name     string
		call     func() error
		expected codes.Code
	}{
		{name: "no max_unacked", expected: codes.InvalidArgument, call: func() error {
			return readGroupError(client, &pb.ReadGroupRequest{Group: "new", AckTimeout: hour})
		}},
		{name: "no ack_timeout", expected: codes.InvalidArgument, call: func() error {
			return readGroupError(client, &pb.ReadGroupRequest{Group: "new", MaxUnacked: 1})
		}},
		{name: "start_id past the end", expected: codes.OutOfRange, call: func() error {
			return readGroupError(client, &pb.ReadGroupRequest{Group: "new", MaxUnacked: 1, AckTimeout: hour, StartId: 3})
		}},
		{name: "ack nothing", expected: codes.InvalidArgument, call: func() error { return ack() }},
		{name: "ack past the end", expected: codes.OutOfRange, call: func() error { return ack(1, 2) }},
		{name: "nack nothing", expected: codes.InvalidArgument, call: func() error { return nack(0) }},
		{name: "nack for too long", expected: codes.InvalidArgument, call: func() error { return nack(24*time.Hour+1, 1) }},
		{name: "nack for a negative time", expected: codes.InvalidArgument, call: func() error { return nack(-1, 1) }},
		{name: "too many groups", expected: codes.ResourceExhausted, call: func() error {
			second, err := client.ReadGroup(ctx, &pb.ReadGroupRequest{Group: "second", MaxUnacked: 1, AckTimeout: hour})
			s.Require().NoError(err)
			s.receive(second, 1)

			return readGroupError(client, &pb.ReadGroupRequest{Group: "third", MaxUnacked: 1, AckTimeout: hour})
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() { s.Equal(tc.expected, status.Code(tc.call())) })
	}
}

// ListTopics sorts the names, includes the default topic and leaves out a name
// a response cannot carry.
func (s *TopicsSuite) TestListTopics() {
	ctx := context.Background()
	dir := s.T().TempDir()
	// The name is the single byte 0xff.
	s.Require().NoError(os.MkdirAll(filepath.Join(dir, "topics", "ff"), 0o750))
	_, _, conn := s.serve(dir, 3)
	for _, topic := range []string{"b", "a"} {
		_, err := stratusclient.New(conn).Add(ctx, inputs(1), stratusclient.WithTopic(topic))
		s.Require().NoError(err)
	}

	resp, err := pb.NewStreamServiceClient(conn).ListTopics(ctx, &pb.ListTopicsRequest{})
	s.Require().NoError(err)
	s.Equal([]string{"", "a", "b"}, resp.GetTopics())
}

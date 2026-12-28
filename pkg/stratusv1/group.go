package stratusv1

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

// ListTopics returns the names of all topics, sorted. The default topic's name
// is empty.
func (c *Client) ListTopics(ctx context.Context) ([]string, error) {
	resp, err := c.svc.ListTopics(ctx, &pb.ListTopicsRequest{})
	if err != nil {
		return nil, err
	}

	return resp.GetTopics(), nil
}

// ReadGroup joins a consumer group and reads records as one of its members until
// ctx is canceled. Each record goes to one member; mark it processed with
// AckGroup, or give it back with NackGroup. A record not acked when the read ends
// goes to another member, so a record may arrive more than once.
//
// The first ReadGroup of a group creates it, starting at startID, or at the
// topic's first record for 0; startID is ignored after that. At most maxUnacked
// records are with this member at once. One it holds longer than ackTimeout,
// counted from when the server took it for this member, ends the read with
// codes.Aborted. Both must be above zero.
//
// Tail.Records buffers at most 1024 records. Always cancel ctx when done:
// otherwise the member keeps its records until ackTimeout.
func (c *Client) ReadGroup(
	ctx context.Context, group string, startID, maxUnacked uint64, ackTimeout time.Duration, opts ...CallOption,
) (*Tail, error) {
	resp, err := c.svc.ReadGroup(ctx, &pb.ReadGroupRequest{
		Topic:      topicOf(opts),
		Group:      group,
		StartId:    startID,
		MaxUnacked: maxUnacked,
		AckTimeout: durationpb.New(ackTimeout),
	})
	if err != nil {
		return nil, err
	}

	return newTail(resp, maxUnacked), nil
}

// AckGroup marks records as processed, all of ids or none, and returns once the
// server has stored that. Acking a record again changes nothing, so a failed call
// can be repeated.
func (c *Client) AckGroup(ctx context.Context, group string, ids []uint64, opts ...CallOption) error {
	_, err := c.svc.AckGroup(ctx, &pb.AckGroupRequest{Topic: topicOf(opts), Group: group, Ids: ids})

	return err
}

// NackGroup gives records back to the group, to be delivered again after delay,
// which is 0 to 24h.
func (c *Client) NackGroup(ctx context.Context, group string, ids []uint64, delay time.Duration, opts ...CallOption) error {
	_, err := c.svc.NackGroup(ctx, &pb.NackGroupRequest{
		Topic: topicOf(opts),
		Group: group,
		Ids:   ids,
		Delay: durationpb.New(delay),
	})

	return err
}

// ListGroups describes the consumer groups of a topic, sorted by name.
func (c *Client) ListGroups(ctx context.Context, opts ...CallOption) ([]GroupInfo, error) {
	resp, err := c.svc.ListGroups(ctx, &pb.ListGroupsRequest{Topic: topicOf(opts)})
	if err != nil {
		return nil, err
	}

	return fromProtoGroups(resp.GetGroups()), nil
}

// SetGroupPosition makes nextID the next record the group gets: from the first ID
// in the topic to the ID the next added record will have. It fails with
// codes.FailedPrecondition while the group has members.
func (c *Client) SetGroupPosition(ctx context.Context, group string, nextID uint64, opts ...CallOption) error {
	_, err := c.svc.SetGroupPosition(ctx, &pb.SetGroupPositionRequest{Topic: topicOf(opts), Group: group, NextId: nextID})

	return err
}

// DeleteGroup deletes a group. It fails with codes.FailedPrecondition while the
// group has members.
func (c *Client) DeleteGroup(ctx context.Context, group string, opts ...CallOption) error {
	_, err := c.svc.DeleteGroup(ctx, &pb.DeleteGroupRequest{Topic: topicOf(opts), Group: group})

	return err
}

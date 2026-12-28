package server

import (
	"context"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
)

// ListTopics leaves out a name that is not valid UTF-8, which only a directory
// made by hand can have: a response cannot carry it and would fail as a whole.
func (s *Server) ListTopics(context.Context, *stratusv1.ListTopicsRequest) (*stratusv1.ListTopicsResponse, error) {
	names := slices.DeleteFunc(s.topics.Names(), func(name string) bool { return !utf8.ValidString(name) })

	return &stratusv1.ListTopicsResponse{Topics: names}, nil
}

// ReadGroup makes the caller a member of a group for as long as the call lasts,
// and sends it records.
func (s *Server) ReadGroup(req *stratusv1.ReadGroupRequest, sender grpc.ServerStreamingServer[stratusv1.ReadResponse]) error {
	str, err := s.topics.Get(req.GetTopic())
	if err != nil {
		return toStatus(err)
	}
	topicGroups, err := s.topics.Groups(req.GetTopic())
	if err != nil {
		return toStatus(err)
	}

	// Before the join, which may create the group.
	if s.isShuttingDown() {
		return toStatus(ErrShuttingDown)
	}

	ackTimeout := req.GetAckTimeout().AsDuration()
	member, err := topicGroups.Join(sender.Context(), req.GetGroup(), req.GetStartId(), req.GetMaxUnacked(), ackTimeout)
	if err != nil {
		return toStatus(err)
	}
	defer member.Leave()

	// Watch before the first Next so no record added in between is missed.
	wake, stopWatching := str.Watch()
	defer stopWatching()

	reader := groupReader{str: str, wake: wake, stop: s.shutdown, ackTimeout: ackTimeout}

	return reader.serve(sender, member)
}

// groupReader sends one member of a group its records.
type groupReader struct {
	str        Stream
	wake       <-chan struct{}
	stop       <-chan struct{}
	ackTimeout time.Duration
}

// serve sends the member records until its stream ends, and returns the status it
// ends with.
func (r *groupReader) serve(sender grpc.ServerStreamingServer[stratusv1.ReadResponse], member *groups.Member) error {
	ctx := sender.Context()
	limit := r.str.MaxBatchRecords()
	// recs is reused across reads, as in ReadOffset.
	var recs []*storage.Record
	for {
		from, to, err := member.Next(ctx, limit, r.wake, r.stop)
		if err != nil {
			return toStatus(err)
		}

		recs, err = r.read(ctx, from, to, recs)
		if err != nil {
			return toStatus(err)
		}
		// All of them were removed from the topic. The group sees that itself.
		if len(recs) == 0 {
			continue
		}

		// The message had no room for the rest. Given back before the send, which
		// may take long, so other members can have them.
		if last := recs[len(recs)-1].ID; last < to {
			member.GiveBack(last+1, to)
		}

		out, release := borrowOutputRecords(recs)
		err = sender.Send(&stratusv1.ReadResponse{Records: out})
		release()
		if err != nil {
			return err
		}
		recs = reuseRecords(recs)
	}
}

// read returns records from to to, both included: as many as fit one message,
// with no gap, starting at the first that is still in the topic. It returns none
// when all of them were removed.
//
// While a Delete runs, the WAL loses records before the stream's first ID
// moves, so a read may lack some that seem to be there. read then waits for the
// Delete to end, which wakes it, and reads again. If they stay missing for the
// ack timeout, it returns groups.ErrAckTimeout: the member has held them for
// that long.
func (r *groupReader) read(ctx context.Context, from, to uint64, dst []*storage.Record) ([]*storage.Record, error) {
	var expired <-chan time.Time
	for {
		first := max(from, r.str.FirstID())
		if first > to {
			return dst, nil
		}

		recs, err := r.str.GetBatch(ctx, first, to, dst)
		if err != nil && !errors.Is(err, storage.ErrOutOfBounds) {
			return nil, err
		}
		if count := countConsecutive(recs, first); count > 0 {
			// Cleared, so the slice does not keep them alive while the others are sent.
			clear(recs[count:])

			return recs[:count], nil
		}
		dst = reuseRecords(recs)

		// The Delete ended during the read.
		if r.str.FirstID() > first {
			continue
		}

		if expired == nil {
			expired = time.After(r.ackTimeout)
		}
		select {
		case <-r.wake:
		case <-expired:
			return nil, groups.ErrAckTimeout
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.stop:
			return nil, groups.ErrStopped
		}
	}
}

// countConsecutive is how many of recs, from the start, have the IDs first,
// first+1 and so on.
func countConsecutive(recs []*storage.Record, first uint64) int {
	for i, rec := range recs {
		if rec.ID != first+uint64(i) {
			return i
		}
	}

	return len(recs)
}

func (s *Server) AckGroup(ctx context.Context, req *stratusv1.AckGroupRequest) (*stratusv1.AckGroupResponse, error) {
	topicGroups, err := s.topics.Groups(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	if err := topicGroups.Ack(ctx, req.GetGroup(), req.GetIds()); err != nil {
		return nil, toStatus(err)
	}

	return &stratusv1.AckGroupResponse{}, nil
}

func (s *Server) NackGroup(ctx context.Context, req *stratusv1.NackGroupRequest) (*stratusv1.NackGroupResponse, error) {
	topicGroups, err := s.topics.Groups(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	if err := topicGroups.Nack(ctx, req.GetGroup(), req.GetIds(), req.GetDelay().AsDuration()); err != nil {
		return nil, toStatus(err)
	}

	return &stratusv1.NackGroupResponse{}, nil
}

func (s *Server) ListGroups(_ context.Context, req *stratusv1.ListGroupsRequest) (*stratusv1.ListGroupsResponse, error) {
	topicGroups, err := s.topics.Groups(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	infos := topicGroups.List()
	out := make([]*stratusv1.GroupInfo, 0, len(infos))
	for i := range infos {
		info := &infos[i]
		out = append(out, &stratusv1.GroupInfo{
			Name:           info.Name,
			Position:       info.Position,
			Lag:            info.Lag,
			Held:           info.Held,
			Delayed:        info.Delayed,
			AckedAhead:     info.AckedAhead,
			Members:        uint64(max(info.Members, 0)),
			RemovedRecords: info.Removed,
		})
	}

	return &stratusv1.ListGroupsResponse{Groups: out}, nil
}

func (s *Server) SetGroupPosition(
	ctx context.Context, req *stratusv1.SetGroupPositionRequest,
) (*stratusv1.SetGroupPositionResponse, error) {
	topicGroups, err := s.topics.Groups(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	if err := topicGroups.SetPosition(ctx, req.GetGroup(), req.GetNextId()); err != nil {
		return nil, toStatus(err)
	}

	return &stratusv1.SetGroupPositionResponse{}, nil
}

func (s *Server) DeleteGroup(ctx context.Context, req *stratusv1.DeleteGroupRequest) (*stratusv1.DeleteGroupResponse, error) {
	topicGroups, err := s.topics.Groups(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	if err := topicGroups.Delete(ctx, req.GetGroup()); err != nil {
		return nil, toStatus(err)
	}

	return &stratusv1.DeleteGroupResponse{}, nil
}

package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

// timeToken is where the next FindByTime page starts and the request it
// belongs to. A client gets it as base64 of its JSON. End is zero for a read
// without an end. Topic is bytes, which JSON holds in base64, so no name makes
// a token much longer than another.
type timeToken struct {
	NextID uint64    `json:"next_id"`
	EndID  uint64    `json:"end_id"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
	Topic  []byte    `json:"topic"`
}

func (t *timeToken) encode() (string, error) {
	data, err := json.Marshal(t)
	if err != nil {
		return "", err
	}

	return base64.RawURLEncoding.EncodeToString(data), nil
}

// decodeTimeToken reads a token sent with a request for start, end and topic.
// ok is false when it cannot be decoded or was made for another request.
func decodeTimeToken(encoded string, start, end time.Time, topic string) (token timeToken, ok bool) {
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return timeToken{}, false
	}
	if err := json.Unmarshal(data, &token); err != nil {
		return timeToken{}, false
	}

	ok = token.NextID > 0 && token.NextID <= token.EndID &&
		token.Start.Equal(start) && token.End.Equal(end) && string(token.Topic) == topic

	return token, ok
}

// timeRange returns the times of a request. A zero end means the request has
// none: the field is unset or zero.
func timeRange(req *stratusv1.FindByTimeRequest) (start, end time.Time, err error) {
	if err := req.GetStart().CheckValid(); err != nil {
		return time.Time{}, time.Time{}, status.Error(codes.InvalidArgument, "start must be set to a valid time")
	}
	start = req.GetStart().AsTime()

	if req.GetEnd().GetSeconds() == 0 && req.GetEnd().GetNanos() == 0 {
		return start, time.Time{}, nil
	}

	if err := req.GetEnd().CheckValid(); err != nil {
		return time.Time{}, time.Time{}, status.Error(codes.InvalidArgument, "end must be a valid time")
	}
	end = req.GetEnd().AsTime()
	if end.Before(start) {
		return time.Time{}, time.Time{}, status.Error(codes.InvalidArgument, "end must not be before start")
	}

	return start, end, nil
}

// FindByTime returns one page of the records written in a time range. The
// first call searches for the range's first and last IDs; the token carries
// them, so later pages do not search and records added meanwhile are not in
// them.
func (s *Server) FindByTime(ctx context.Context, req *stratusv1.FindByTimeRequest) (*stratusv1.FindByTimeResponse, error) {
	start, end, err := timeRange(req)
	if err != nil {
		return nil, err
	}

	var token timeToken
	if req.GetToken() != "" {
		var ok bool
		if token, ok = decodeTimeToken(req.GetToken(), start, end, req.GetTopic()); !ok {
			return nil, status.Error(codes.InvalidArgument, "token is not valid for this request")
		}
	}

	str, err := s.topics.Get(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	var page stream.TimePage
	if token.NextID > 0 {
		page, err = str.NextByTime(ctx, token.NextID, token.EndID)
	} else {
		page, err = str.FindByTime(ctx, start, end)
	}
	if err != nil {
		return nil, toStatus(err)
	}

	resp := &stratusv1.FindByTimeResponse{Records: toTimedRecords(page.Records)}
	if page.NextID > 0 {
		next := timeToken{NextID: page.NextID, EndID: page.EndID, Start: start, End: end, Topic: []byte(req.GetTopic())}
		if resp.NextToken, err = next.encode(); err != nil {
			return nil, toStatus(err)
		}
	}

	return resp, nil
}

func toTimedRecords(in []*storage.TimedRecord) []*stratusv1.TimedRecord {
	out := make([]*stratusv1.TimedRecord, 0, len(in))
	for _, r := range in {
		out = append(out, &stratusv1.TimedRecord{
			Id:        r.ID,
			WrittenAt: timestamppb.New(r.WrittenAt),
			RawData:   r.Bytes,
		})
	}

	return out
}

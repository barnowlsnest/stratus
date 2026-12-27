package server

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	stratusv1api "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

var writeTime = time.Date(2026, 1, 2, 9, 0, 0, 5, time.UTC)

// timeServer is a server whose pages hold two records and whose records are
// all written at writeTime, with five records in it.
func (s *ServerSuite) timeServer() (str Stream, client *stratusv1.Client) {
	s.T().Helper()

	str, client = s.startServerWith(storage.WithMaxRangeRecords(2), storage.WithClock(func() time.Time { return writeTime }))
	_, err := str.Add(context.Background(), s.newRecords(5))
	s.Require().NoError(err)

	return str, client
}

// A record comes back with its ID, payload and write time.
func (s *ServerSuite) TestFindByTimeRecord() {
	str, client := s.startServerWith(storage.WithClock(func() time.Time { return writeTime }))
	_, err := str.Add(context.Background(), []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}})
	s.Require().NoError(err)
	expected := stratusv1.TimePage{Records: []stratusv1.TimedRecord{{ID: 1, WrittenAt: writeTime, RawData: []byte("a")}}}

	tests := []struct {
		name     string
		end      time.Time
		expected stratusv1.TimePage
	}{
		{name: "no end", expected: expected},
		{name: "end of 0", end: time.Unix(0, 0), expected: expected},
		{name: "end on the write time", end: writeTime, expected: expected},
	}
	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual, err := client.FindByTime(context.Background(), writeTime, tc.end, "")
			s.Require().NoError(err)
			s.Equal(tc.expected, actual)
		})
	}

	actual, err := client.FindByTime(context.Background(), writeTime.Add(1), time.Time{}, "")
	s.Require().NoError(err)
	s.Empty(actual.Records)
	s.Empty(actual.NextToken)
}

// Following the tokens gives every record once, without the ones added after
// the first page.
func (s *ServerSuite) TestFindByTimePages() {
	for _, end := range []time.Time{{}, writeTime.Add(time.Hour)} {
		str, client := s.timeServer()

		var actual []uint64
		token := ""
		for {
			page, err := client.FindByTime(context.Background(), writeTime, end, token)
			s.Require().NoError(err)
			for _, r := range page.Records {
				actual = append(actual, r.ID)
			}
			if token = page.NextToken; token == "" {
				break
			}
			_, err = str.Add(context.Background(), s.newRecords(1))
			s.Require().NoError(err)
		}

		s.Equal([]uint64{1, 2, 3, 4, 5}, actual)
	}
}

// Deleting the record the next page starts from fails that page with
// OUT_OF_RANGE; deleting records already read does not.
func (s *ServerSuite) TestFindByTimeAfterDelete() {
	tests := []struct {
		name     string
		upTo     uint64
		expected codes.Code
	}{
		{name: "only read records deleted", upTo: 3, expected: codes.OK},
		{name: "next record deleted", upTo: 4, expected: codes.OutOfRange},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str, client := s.timeServer()
			page, err := client.FindByTime(context.Background(), writeTime, time.Time{}, "")
			s.Require().NoError(err)
			_, err = str.Del(context.Background(), tc.upTo)
			s.Require().NoError(err)

			_, err = client.FindByTime(context.Background(), writeTime, time.Time{}, page.NextToken)
			s.Equal(tc.expected, status.Code(err))
		})
	}
}

// Requests with a missing or invalid time, or a token that is broken or
// belongs to another request, are INVALID_ARGUMENT.
func (s *ServerSuite) TestFindByTimeInvalid() {
	str, client := s.timeServer()
	page, err := client.FindByTime(context.Background(), writeTime, time.Time{}, "")
	s.Require().NoError(err)
	token := page.NextToken
	s.Require().NotEmpty(token)

	backwards, err := (&timeToken{NextID: 3, EndID: 2, Start: writeTime}).encode()
	s.Require().NoError(err)
	zero, err := (&timeToken{EndID: 2, Start: writeTime}).encode()
	s.Require().NoError(err)

	start := timestamppb.New(writeTime)
	later := timestamppb.New(writeTime.Add(1))
	invalid := &timestamppb.Timestamp{Seconds: 1, Nanos: -1}

	tests := []struct {
		name string
		req  *stratusv1api.FindByTimeRequest
	}{
		{name: "no start", req: &stratusv1api.FindByTimeRequest{End: later}},
		{name: "invalid start", req: &stratusv1api.FindByTimeRequest{Start: invalid}},
		{name: "invalid end", req: &stratusv1api.FindByTimeRequest{Start: start, End: invalid}},
		{name: "end before start", req: &stratusv1api.FindByTimeRequest{Start: later, End: start}},
		{name: "token not base64", req: &stratusv1api.FindByTimeRequest{Start: start, Token: "!"}},
		{name: "token not JSON", req: &stratusv1api.FindByTimeRequest{Start: start, Token: "AAAA"}},
		{name: "token with no next ID", req: &stratusv1api.FindByTimeRequest{Start: start, Token: zero}},
		{name: "token past its end", req: &stratusv1api.FindByTimeRequest{Start: start, Token: backwards}},
		{name: "token of another start", req: &stratusv1api.FindByTimeRequest{Start: later, Token: token}},
		{name: "token of another end", req: &stratusv1api.FindByTimeRequest{Start: start, End: later, Token: token}},
		{name: "token of another topic", req: &stratusv1api.FindByTimeRequest{Start: start, Token: token, Topic: "orders"}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			_, err := New(oneTopic{str}).FindByTime(context.Background(), tc.req)
			s.Equal(codes.InvalidArgument, status.Code(err))
		})
	}
}

// The longest token stays within the 512 bytes the README tells clients to add
// to their receive limit.
func (s *ServerSuite) TestTimeTokenSize() {
	latest := time.Date(9999, 12, 31, 23, 59, 59, 999_999_999, time.UTC)
	token, err := (&timeToken{
		NextID: ^uint64(0), EndID: ^uint64(0), Start: latest, End: latest, Topic: []byte(strings.Repeat("\x01", 127)),
	}).encode()
	s.Require().NoError(err)
	// 40 bytes are left for the write time, a larger ID and framing.
	s.LessOrEqual(len(token), 512-40)
}

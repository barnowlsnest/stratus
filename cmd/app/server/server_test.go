package server

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	stratusv1api "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
	"github.com/barnowlsnest/stratus/internal/topics"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const readOffsetWait = 5 * time.Second

type ServerSuite struct {
	suite.Suite
	nextKey uint64
}

func TestServerSuite(t *testing.T) {
	suite.Run(t, new(ServerSuite))
}

func (s *ServerSuite) newRecords(count int) []*storage.Record {
	records := make([]*storage.Record, 0, count)
	for range count {
		s.nextKey++
		records = append(records, &storage.Record{DedupKey: s.nextKey, Bytes: fmt.Appendf(nil, "rec-%d", s.nextKey)})
	}

	return records
}

// Each output record carries the ID and payload of the record it came from.
func (s *ServerSuite) TestToOutputRecords() {
	tests := []struct {
		name  string
		input []*storage.Record
	}{
		{name: "no records", input: nil},
		{name: "one record", input: []*storage.Record{{ID: 7, Bytes: []byte("a")}}},
		{name: "several records", input: []*storage.Record{{ID: 1, Bytes: []byte("a")}, {ID: 2, Bytes: []byte("bb")}, {ID: 3, Bytes: []byte("c")}}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual := toOutputRecords(tc.input)
			s.Require().Len(actual, len(tc.input))
			for i, expected := range tc.input {
				s.Equal(expected.ID, actual[i].GetId())
				s.Equal(expected.Bytes, actual[i].GetRawData())
			}
		})
	}
}

// borrowOutputRecords matches toOutputRecords and is safe to release after use.
func (s *ServerSuite) TestBorrowOutputRecords() {
	input := []*storage.Record{{ID: 1, Bytes: []byte("a")}, {ID: 2, Bytes: []byte("bb")}}
	actual, release := borrowOutputRecords(input)
	s.Require().Len(actual, len(input))
	for i, expected := range input {
		s.Equal(expected.ID, actual[i].GetId())
		s.Equal(expected.Bytes, actual[i].GetRawData())
	}
	release()

	// A second borrow should succeed after release (pool reuse).
	again, release2 := borrowOutputRecords(input)
	s.Require().Len(again, len(input))
	release2()
}

// startServer runs a stream over a fresh WAL and serves it over an in-memory
// connection, returning the stream and a connected client.
func (s *ServerSuite) startServer() (*stream.Stream, *stratusv1.Client) {
	s.T().Helper()

	return s.startServerWith()
}

// startServerWith is startServer with extra storage options.
func (s *ServerSuite) startServerWith(opts ...storage.Option) (*stream.Stream, *stratusv1.Client) {
	s.T().Helper()

	return s.startServing(nil, nil, opts...)
}

// startServing is startServerWith on a gRPC server made with srvOpts, serving
// wrap(str) in place of str when wrap is not nil.
func (s *ServerSuite) startServing(
	wrap func(Stream) Stream, srvOpts []grpc.ServerOption, opts ...storage.Option,
) (*stream.Stream, *stratusv1.Client) {
	s.T().Helper()

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)

	st, err := storage.New(context.Background(), append([]storage.Option{
		storage.WithWAL(w),
		storage.WithDir(dir),
		storage.WithDeduplicator(dedup.New(0)),
	}, opts...)...)
	s.Require().NoError(err)

	str, err := stream.New(
		stream.WithStorage(st),
		stream.WithCache(ring.New[storage.Record](1024)),
		stream.WithSubscriberBuffer(16),
	)
	s.Require().NoError(err)

	var wg sync.WaitGroup
	wg.Go(func() { _ = str.Start(context.Background()) })
	s.Require().NoError(str.WaitForStart(context.Background(), readOffsetWait))

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(srvOpts...)
	var served Stream = str
	if wrap != nil {
		served = wrap(str)
	}
	stratusv1api.RegisterStreamServiceServer(srv, New(oneTopic{served}))
	wg.Go(func() { _ = srv.Serve(lis) })

	client, err := stratusv1.Dial("passthrough:///bufnet", stratusv1.WithInsecure(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)

	s.T().Cleanup(func() {
		_ = client.Close()
		srv.Stop()
		str.Stop(context.Background())
		wg.Wait()
		_ = w.Close()
	})

	return str, client
}

// receiveIDs reads count records from ch, or fails once readOffsetWait passes.
func (s *ServerSuite) receiveIDs(ch <-chan stratusv1.OutputRecord, count int) []uint64 {
	s.T().Helper()

	ids := make([]uint64, 0, count)
	deadline := time.After(readOffsetWait)
	for len(ids) < count {
		select {
		case r, ok := <-ch:
			if !ok {
				return ids
			}
			ids = append(ids, r.ID)
		case <-deadline:
			return ids
		}
	}

	return ids
}

// The client's ReadOffset buffers a bounded number of records whatever
// max_records is, so a huge max_records still delivers records. Sizing the
// buffer by max_records made this one panic.
func (s *ServerSuite) TestReadOffsetHugeMaxRecords() {
	str, client := s.startServer()
	_, err := str.Add(context.Background(), s.newRecords(5))
	s.Require().NoError(err)

	tail, err := client.ReadOffset(context.Background(), 1, 1<<40, readOffsetWait)
	s.Require().NoError(err)
	s.Equal([]uint64{1, 2, 3, 4, 5}, s.receiveIDs(tail.Records(), 5))
}

// A tail starting further behind than one message can carry still receives
// every record. It used to get its whole backlog in one message, which a client
// with gRPC's default 4 MiB receive limit rejected, so it never caught up. The
// batch size is raised so only the byte budget bounds the messages.
func (s *ServerSuite) TestReadOffsetCatchesUpFromFarBehind() {
	const (
		batches   = 80
		batchSize = 256
		payload   = 256
		total     = batches * batchSize
	)

	str, client := s.startServerWith(storage.WithMaxReadBatchSize(1 << 20))
	for range batches {
		records := s.newRecords(batchSize)
		for _, r := range records {
			r.Bytes = make([]byte, payload)
		}
		_, err := str.Add(context.Background(), records)
		s.Require().NoError(err)
	}

	tail, err := client.ReadOffset(context.Background(), 1, 1<<40, readOffsetWait)
	s.Require().NoError(err)

	expected := make([]uint64, 0, total)
	for id := uint64(1); id <= total; id++ {
		expected = append(expected, id)
	}
	s.Equal(expected, s.receiveIDs(tail.Records(), total))
}

// sizeSender is a ReadOffset stream that records how many records and encoded
// bytes each response carried.
type sizeSender struct {
	grpc.ServerStreamingServer[stratusv1api.ReadResponse]
	sizes   []int
	records int
}

func (c *sizeSender) Context() context.Context { return context.Background() }

func (c *sizeSender) Send(response *stratusv1api.ReadResponse) error {
	c.sizes = append(c.sizes, proto.Size(response))
	c.records += len(response.GetRecords())

	return nil
}

// Every ReadOffset message encodes to at most 32 KiB, so gRPC sends it from a
// 32 KB pooled buffer instead of a 1 MB one. Many small records are the worst
// case, as protobuf's per-record overhead is then a large share of the message:
// 1024 records of 31 bytes fit a payload-only budget but encode to about 43 KB.
func (s *ServerSuite) TestReadOffsetMessagesFitPooledBuffer() {
	const (
		total        = 2000
		payload      = 31
		pooledBuffer = 32 << 10
	)

	str, _ := s.startServerWith(storage.WithMaxReadBatchSize(1024))
	records := s.newRecords(total)
	for _, r := range records {
		r.Bytes = make([]byte, payload)
	}
	_, err := str.Add(context.Background(), records)
	s.Require().NoError(err)

	sender := &sizeSender{}
	req := &stratusv1api.ReadOffsetRequest{StartId: 1, MaxRecords: total + 1, Timeout: durationpb.New(readOffsetWait)}
	s.Require().NoError(New(oneTopic{str}).ReadOffset(req, sender))

	s.Equal(total, sender.records)
	s.Greater(len(sender.sizes), 1)
	for _, actual := range sender.sizes {
		s.LessOrEqual(actual, pooledBuffer)
	}
}

// busyStream always has the next record ready, so a tail reading it never
// catches up and never waits for a wake-up.
type busyStream struct {
	Stream
}

func (busyStream) GetBatch(_ context.Context, fromID, _ uint64, dst []*storage.Record) ([]*storage.Record, error) {
	return append(dst, &storage.Record{ID: fromID}), nil
}

func (busyStream) FirstID() uint64 { return 1 }

func (busyStream) Watch() (wake <-chan struct{}, stop func()) {
	return make(chan struct{}), func() {}
}

// countingSender is a ReadOffset stream that accepts every response.
type countingSender struct {
	grpc.ServerStreamingServer[stratusv1api.ReadResponse]
	sent int
}

func (c *countingSender) Context() context.Context { return context.Background() }

func (c *countingSender) Send(*stratusv1api.ReadResponse) error {
	c.sent++

	return nil
}

// A tail that always has records to read still stops at its timeout. It used
// to check the timeout only while waiting, which such a tail never does.
func (s *ServerSuite) TestReadOffsetStopsAtTimeoutWhileBusy() {
	srv := New(oneTopic{busyStream{}})
	sender := &countingSender{}
	req := &stratusv1api.ReadOffsetRequest{
		StartId:    1,
		MaxRecords: 1 << 40,
		Timeout:    durationpb.New(readOffsetMinTimeout),
	}

	done := make(chan error, 1)
	go func() { done <- srv.ReadOffset(req, sender) }()

	select {
	case err := <-done:
		s.NoError(err)
		s.Positive(sender.sent)
	case <-time.After(readOffsetWait):
		s.Fail("ReadOffset kept reading past its timeout")
	}
}

// Every open tail receives records added while it waits, not only the ones
// there when it started, and each tail is woken on its own channel.
func (s *ServerSuite) TestReadOffsetTailsNewRecords() {
	tests := []struct {
		name  string
		tails int
	}{
		{name: "one tail", tails: 1},
		{name: "several tails", tails: 3},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str, client := s.startServer()
			_, err := str.Add(context.Background(), s.newRecords(5))
			s.Require().NoError(err)

			// max_records of 11 sends IDs 1..10; see ReadOffset.
			tails := make([]<-chan stratusv1.OutputRecord, 0, tc.tails)
			for range tc.tails {
				tail, readErr := client.ReadOffset(context.Background(), 1, 11, readOffsetWait)
				s.Require().NoError(readErr)
				tails = append(tails, tail.Records())
			}

			// Every tail has read what existed and is waiting before more arrive.
			for _, ch := range tails {
				s.Equal([]uint64{1, 2, 3, 4, 5}, s.receiveIDs(ch, 5))
			}

			_, err = str.Add(context.Background(), s.newRecords(5))
			s.Require().NoError(err)

			for _, ch := range tails {
				s.Equal([]uint64{6, 7, 8, 9, 10}, s.receiveIDs(ch, 5))
			}
		})
	}
}

// idleStream has nothing to read, so a tail reading it is caught up and waits
// for a wake-up that never comes. onRead, when set, runs inside every read.
type idleStream struct {
	Stream
	onRead func()
}

func (f *idleStream) GetBatch(_ context.Context, _, _ uint64, dst []*storage.Record) ([]*storage.Record, error) {
	if f.onRead != nil {
		f.onRead()
	}

	return dst, nil
}

func (*idleStream) FirstID() uint64 { return 1 }

func (*idleStream) Watch() (wake <-chan struct{}, stop func()) {
	return make(chan struct{}), func() {}
}

// Shutdown ends open tails with UNAVAILABLE, whether they are waiting for
// records or always have more to read, and tails opened after it end at once.
// A tail used to run until its own timeout, up to 24h, and GracefulStop waited
// for it.
func (s *ServerSuite) TestReadOffsetEndsOnShutdown() {
	const (
		// before the tail opens
		shutdownBefore = iota
		// inside the tail's read, so the tail is sure to wait after it
		shutdownWhileReading
		// once the tail is running
		shutdownAfter
	)

	tests := []struct {
		name     string
		busy     bool
		shutdown int
	}{
		{name: "caught-up tail", shutdown: shutdownWhileReading},
		{name: "busy tail", busy: true, shutdown: shutdownAfter},
		{name: "tail opened after shutdown", shutdown: shutdownBefore},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			idle := &idleStream{}
			var str Stream = idle
			if tc.busy {
				str = busyStream{}
			}

			srv := New(oneTopic{str})
			switch tc.shutdown {
			case shutdownBefore:
				srv.Shutdown()
			case shutdownWhileReading:
				idle.onRead = srv.Shutdown
			}

			req := &stratusv1api.ReadOffsetRequest{
				StartId:    1,
				MaxRecords: 1 << 40,
				Timeout:    durationpb.New(time.Hour),
			}
			done := make(chan error, 1)
			go func() { done <- srv.ReadOffset(req, &countingSender{}) }()

			if tc.shutdown == shutdownAfter {
				srv.Shutdown()
			}

			select {
			case err := <-done:
				expected := codes.Unavailable
				actual := status.Code(err)
				s.Equal(expected, actual)
			case <-time.After(readOffsetWait):
				s.Fail("ReadOffset kept running after Shutdown")
			}
		})
	}
}

// Unary RPCs keep working after Shutdown, so the ones in progress when it is
// called finish normally.
func (s *ServerSuite) TestUnaryWorksAfterShutdown() {
	str, _ := s.startServer()
	srv := New(oneTopic{str})
	srv.Shutdown()

	res, err := srv.Add(context.Background(), &stratusv1api.AddRequest{
		Records: []*stratusv1api.InputRecord{{DedupKey: 1, RawData: []byte("v")}},
	})
	s.Require().NoError(err)
	s.Equal(uint64(1), res.GetAddedRecords().GetStart())

	read, err := srv.ReadRange(context.Background(), &stratusv1api.ReadRangeRequest{StartId: 1, EndId: 1})
	s.Require().NoError(err)
	s.Len(read.GetRecords(), 1)
}

func (s *ServerSuite) TestShutdownTwice() {
	srv := New(oneTopic{&idleStream{}})
	s.NotPanics(func() {
		srv.Shutdown()
		srv.Shutdown()
	})
}

// An Add with a dedup key of 0 fails with INVALID_ARGUMENT through the client.
// Clients' receive-limit headroom (grpc_max_recv_msg_size + 10 bytes) relies on
// it: a stored record was always sent with a key of at least 1 byte.
func (s *ServerSuite) TestAddRefusesZeroDedupKey() {
	_, client := s.startServerWith()

	_, err := client.Add(context.Background(), []stratusv1.InputRecord{{DedupKey: 0, RawData: []byte("a")}})
	s.Equal(codes.InvalidArgument, status.Code(err), err)
}

// A server that is shutting down, a stream whose live feed has failed, and a
// broken WAL all report UNAVAILABLE so clients retry elsewhere or later.
func (s *ServerSuite) TestToStatusUnavailable() {
	tests := []struct {
		name string
		err  error
	}{
		{name: "shutting down", err: ErrShuttingDown},
		{name: "feed stopped", err: stream.ErrFeedStopped},
		{name: "wal broken", err: wal.ErrBroken},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			expected := codes.Unavailable
			actual := status.Code(toStatus(fmt.Errorf("wrapped: %w", tc.err)))
			s.Equal(expected, actual)
		})
	}
}

// ReadRange answers INVALID_ARGUMENT, through the client, to a zero start or
// end ID and to a range that holds more than max_range_records once clamped to
// the stream; a range within the limit is read.
func (s *ServerSuite) TestReadRangeLimit() {
	str, client := s.startServerWith(storage.WithMaxRangeRecords(3))
	_, err := str.Add(context.Background(), s.newRecords(5))
	s.Require().NoError(err)

	tests := []struct {
		name         string
		startID      uint64
		endID        uint64
		expectedCode codes.Code
		expectedIDs  []uint64
	}{
		{name: "range of exactly the limit", startID: 2, endID: 4, expectedCode: codes.OK, expectedIDs: []uint64{2, 3, 4}},
		{name: "within limit once clamped", startID: 4, endID: 100, expectedCode: codes.OK, expectedIDs: []uint64{4, 5}},
		{name: "one past the limit", startID: 1, endID: 4, expectedCode: codes.InvalidArgument},
		{name: "zero end", startID: 1, endID: 0, expectedCode: codes.InvalidArgument},
		{name: "zero start", startID: 0, endID: 2, expectedCode: codes.InvalidArgument},
		{name: "empty request", startID: 0, endID: 0, expectedCode: codes.InvalidArgument},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			records, readErr := client.ReadRange(context.Background(), tc.startID, tc.endID, 0)
			s.Equal(tc.expectedCode, status.Code(readErr))

			actual := make([]uint64, 0, len(records))
			for _, r := range records {
				actual = append(actual, r.ID)
			}
			s.Equal(tc.expectedIDs, nilIfEmpty(actual))
		})
	}
}

func nilIfEmpty(ids []uint64) []uint64 {
	if len(ids) == 0 {
		return nil
	}

	return ids
}

// GetStreamInfo reports the storage's max_range_records: the configured value,
// or the default when none is set.
func (s *ServerSuite) TestGetStreamInfoMaxRangeRecords() {
	tests := []struct {
		name     string
		opts     []storage.Option
		expected uint64
	}{
		{name: "configured", opts: []storage.Option{storage.WithMaxRangeRecords(3)}, expected: 3},
		{name: "default", expected: storage.DefaultMaxRangeRecords},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			_, client := s.startServerWith(tc.opts...)

			info, err := client.GetStreamInfo(context.Background())
			s.Require().NoError(err)
			s.Equal(tc.expected, info.MaxRangeRecords)
		})
	}
}

// oneTopic is a Topics where every topic is str.
type oneTopic struct {
	str Stream
}

func (t oneTopic) Get(string) (Stream, error) { return t.str, nil }

func (t oneTopic) GetOrCreate(context.Context, string, []*storage.Record) (Stream, error) {
	return t.str, nil
}

func (oneTopic) Groups(string) (*groups.Groups, error) { return nil, topics.ErrNotFound }

func (oneTopic) Names() []string { return nil }

func (oneTopic) StopCreating() {}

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

// timelessStream answers every later page with a record from before write times
// were stored.
type timelessStream struct {
	Stream
}

func (timelessStream) NextByTime(context.Context, uint64, uint64) (stream.TimePage, error) {
	return stream.TimePage{Records: []*storage.TimedRecord{{Record: storage.Record{ID: 1}}}}, nil
}

// A token changed to lead to records outside its time range is refused, and
// none of them are returned.
func (s *ServerSuite) TestFindByTimeChangedToken() {
	str, _ := s.timeServer()

	tests := []struct {
		name     string
		str      Stream
		start    time.Time
		end      time.Time
		expected codes.Code
	}{
		{name: "in range", str: str, start: writeTime, end: writeTime, expected: codes.OK},
		{name: "in range, no end", str: str, start: writeTime, expected: codes.OK},
		{name: "written before start", str: str, start: writeTime.Add(1), expected: codes.InvalidArgument},
		{name: "written after end", str: str, start: writeTime.Add(-2), end: writeTime.Add(-1), expected: codes.InvalidArgument},
		{name: "no write time", str: timelessStream{}, start: time.Time{}, expected: codes.InvalidArgument},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			token, err := (&timeToken{NextID: 1, EndID: 2, Start: tc.start, End: tc.end}).encode()
			s.Require().NoError(err)
			req := &stratusv1api.FindByTimeRequest{Start: timestamppb.New(tc.start), Token: token}
			if !tc.end.IsZero() {
				req.End = timestamppb.New(tc.end)
			}

			actual, err := New(oneTopic{tc.str}).FindByTime(context.Background(), req)
			s.Equal(tc.expected, status.Code(err))
			s.Equal(tc.expected == codes.OK, len(actual.GetRecords()) > 0)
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

package main

import (
	"context"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/app/config"
	"github.com/barnowlsnest/stratus/cmd/app/server"
	"github.com/barnowlsnest/stratus/internal/storage"
	stratusclient "github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// readHeadroom is how many bytes larger than the Add that wrote it a record
// can be when read back: its ID takes up to 9 bytes more than its dedup key
// (a 10-byte varint against at least 1, as a key of 0 is refused), and its
// length prefix 1 more when the larger record crosses a varint boundary.
const readHeadroom = 10

// addRequest is an Add of one record of size bytes with dedup key 1, the
// smallest key a stored record can have.
func addRequest(size int) *stratusv1.AddRequest {
	return &stratusv1.AddRequest{Records: []*stratusv1.InputRecord{{DedupKey: 1, RawData: make([]byte, size)}}}
}

// readResponse is a read of one record of size bytes with the largest ID.
func readResponse(size int) *stratusv1.ReadResponse {
	return &stratusv1.ReadResponse{Records: []*stratusv1.OutputRecord{{Id: math.MaxUint64, RawData: make([]byte, size)}}}
}

// payloadForAdd returns the payload size whose addRequest encodes to exactly
// size bytes.
func (s *GRPCServerSuite) payloadForAdd(size int) int {
	s.T().Helper()

	for n := size; n > 0; n-- {
		if proto.Size(addRequest(n)) == size {
			return n
		}
	}
	s.FailNow("no payload encodes to that size", size)

	return 0
}

// An Add that encodes to exactly grpc_max_recv_msg_size is accepted, and one
// byte more is refused with RESOURCE_EXHAUSTED.
func (s *GRPCServerSuite) TestMaxRecvMsgSizeBoundary() {
	tests := []struct {
		name         string
		limit        int
		requestSize  int
		expectedCode codes.Code
	}{
		{name: "default limit, exactly", limit: config.DefaultGRPCMaxRecvMsgSize,
			requestSize: config.DefaultGRPCMaxRecvMsgSize, expectedCode: codes.OK},
		{name: "default limit, one byte over", limit: config.DefaultGRPCMaxRecvMsgSize,
			requestSize: config.DefaultGRPCMaxRecvMsgSize + 1, expectedCode: codes.ResourceExhausted},
		{name: "raised limit, exactly", limit: 6 << 20, requestSize: 6 << 20, expectedCode: codes.OK},
		{name: "raised limit, one byte over", limit: 6 << 20, requestSize: 6<<20 + 1, expectedCode: codes.ResourceExhausted},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			req := addRequest(s.payloadForAdd(tc.requestSize))
			s.Require().Equal(tc.requestSize, proto.Size(req))

			client := s.serve(&config.Config{MaxConcurrentStreams: 16, GRPCMaxRecvMsgSize: tc.limit}, acceptingStream{})

			_, err := client.Add(context.Background(), req)
			s.Equal(tc.expectedCode, status.Code(err), err)
		})
	}
}

// oneRecordStream returns the same record from every read.
type oneRecordStream struct {
	server.Stream
	record *storage.Record
}

func (f oneRecordStream) Get(_ context.Context, _, _ uint64, dst []*storage.Record) ([]*storage.Record, error) {
	return append(dst, f.record), nil
}

func (f oneRecordStream) GetBatch(_ context.Context, _, _ uint64, dst []*storage.Record) ([]*storage.Record, error) {
	return append(dst, f.record), nil
}

func (oneRecordStream) FirstID() uint64 { return 1 }

func (oneRecordStream) Watch() (wake <-chan struct{}, stop func()) {
	return make(chan struct{}), func() {}
}

// A record written by an Add of exactly L bytes, read back with the largest ID,
// is L + 10 bytes: a client whose receive limit is L + 9 fails on it with
// RESOURCE_EXHAUSTED on ReadRange and ReadOffset, and one at L + 10 reads it.
func (s *GRPCServerSuite) TestReadHeadroom() {
	// The worst case needs the read to cross a length-prefix boundary, here
	// 2 MiB, that the Add stays under. The largest gap around it must be
	// exactly readHeadroom: smaller would make the documented +10 wasteful,
	// larger would make it wrong.
	payload, gap := 0, 0
	for n := 1<<21 - 64; n < 1<<21+64; n++ {
		if d := proto.Size(readResponse(n)) - proto.Size(addRequest(n)); d > gap {
			payload, gap = n, d
		}
	}
	s.Require().Equal(readHeadroom, gap, "largest gap between a read and its Add")
	limit := proto.Size(addRequest(payload))

	tests := []struct {
		name         string
		clientLimit  int
		expectedRecs int
		expectedCode codes.Code
	}{
		{name: "limit + 9", clientLimit: limit + readHeadroom - 1, expectedCode: codes.ResourceExhausted},
		{name: "limit + 10", clientLimit: limit + readHeadroom, expectedRecs: 1, expectedCode: codes.OK},
	}

	str := oneRecordStream{record: &storage.Record{ID: math.MaxUint64, DedupKey: 1, Bytes: make([]byte, payload)}}
	for _, tc := range tests {
		s.Run(tc.name, func() {
			recvLimit, err := stratusclient.WithMaxRecvMsgSize(tc.clientLimit)
			s.Require().NoError(err)
			conn := s.serveConn(&config.Config{MaxConcurrentStreams: 16, GRPCMaxRecvMsgSize: limit}, str, recvLimit)
			client := stratusclient.New(conn)

			records, err := client.ReadRange(context.Background(), 1, 1, time.Minute)
			s.Equal(tc.expectedCode, status.Code(err), err)
			s.Len(records, tc.expectedRecs)

			// max_records of 2 ends the tail after its one record.
			tail, err := client.ReadOffset(context.Background(), 1, 2, time.Minute)
			s.Require().NoError(err)
			received := 0
			for range tail.Records() {
				received++
			}
			s.Equal(tc.expectedRecs, received)
			s.Equal(tc.expectedCode, status.Code(tail.Err()), tail.Err())
		})
	}
}

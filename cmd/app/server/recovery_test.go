package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const (
	// panicKey makes panicStream.Add panic; panicID makes its GetBatch panic.
	panicKey = 1 << 62
	panicID  = 1 << 61

	testMethod = "/stratus.v1.StreamService/Test"
	// secretCause stands for server internals a client must never see.
	secretCause = "open /var/lib/stratus/wal/000001.seg: input/output error"
)

// syncBuffer is a log destination that handlers and the test use at once.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

func newTestLogger() (*logger.Logger, *syncBuffer) {
	out := &syncBuffer{}

	return logger.New(logger.Config{Level: logger.DebugLevel, Format: logger.TextFormat, Output: out}), out
}

// panicStream is the real stream, except that Add panics on a batch starting
// with panicKey and GetBatch panics on a read from panicID.
type panicStream struct {
	Stream
}

func (p panicStream) Add(ctx context.Context, records []*storage.Record) (stream.AddResult, error) {
	if len(records) > 0 && records[0].DedupKey == panicKey {
		panic("add boom")
	}

	return p.Stream.Add(ctx, records)
}

func (p panicStream) GetBatch(ctx context.Context, fromID, toID uint64, dst []*storage.Record) ([]*storage.Record, error) {
	if fromID == panicID {
		panic("read boom")
	}

	return p.Stream.GetBatch(ctx, fromID, toID, dst)
}

// An error toStatus does not know reaches the client as INTERNAL with a fixed
// text, never with the error's own text, even once it is wrapped: gRPC then
// sends the wrapper's text.
func (s *ServerSuite) TestToStatusHidesUnknownError() {
	actual := status.Convert(toStatus(errors.New(secretCause)))
	s.Equal(codes.Internal, actual.Code())
	s.Equal(internalErrorText, actual.Message())

	wrapped := status.Convert(fmt.Errorf("wrapped: %w", toStatus(errors.New(secretCause))))
	s.Equal(codes.Internal, wrapped.Code())
	s.NotContains(wrapped.Message(), secretCause)
}

// A record larger than wal_max_record_size is the client's mistake: it gets
// INVALID_ARGUMENT with the WAL's text, not the hidden INTERNAL.
func (s *ServerSuite) TestToStatusRecordTooLarge() {
	actual := status.Convert(toStatus(fmt.Errorf("write: %w", wal.ErrRecordTooLarge)))

	s.Equal(codes.InvalidArgument, actual.Code())
	s.Contains(actual.Message(), wal.ErrRecordTooLarge.Error())
}

// The recovery interceptors turn a handler's panic into INTERNAL with a fixed
// text and log it with its stack; they log the cause of an INTERNAL error made
// by toStatus, and leave every other result alone.
func (s *ServerSuite) TestRecoveryInterceptors() {
	tests := []struct {
		name            string
		handler         func() error
		expectedCode    codes.Code
		expectedMessage string
		expectedLog     []string
	}{
		{
			name:            "panic",
			handler:         func() error { panic(secretCause) },
			expectedCode:    codes.Internal,
			expectedMessage: internalErrorText,
			// The stack holds the frame of the handler that panicked.
			expectedLog: []string{"grpc: handler panicked", testMethod, "panic: " + secretCause, "recovery_test.go"},
		},
		{
			name:            "unknown error",
			handler:         func() error { return toStatus(errors.New(secretCause)) },
			expectedCode:    codes.Internal,
			expectedMessage: internalErrorText,
			expectedLog:     []string{"grpc: internal error", testMethod, secretCause},
		},
		{
			name:            "known error",
			handler:         func() error { return toStatus(storage.ErrOutOfBounds) },
			expectedCode:    codes.OutOfRange,
			expectedMessage: storage.ErrOutOfBounds.Error(),
		},
		{name: "no error", handler: func() error { return nil }, expectedCode: codes.OK},
	}

	for _, tc := range tests {
		s.Run(tc.name+"/unary", func() {
			log, out := newTestLogger()
			_, err := UnaryRecoveryInterceptor(log)(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: testMethod},
				func(context.Context, any) (any, error) { return nil, tc.handler() })
			s.checkRecovered(err, out.String(), tc.expectedCode, tc.expectedMessage, tc.expectedLog)
		})
		s.Run(tc.name+"/stream", func() {
			log, out := newTestLogger()
			err := StreamRecoveryInterceptor(log)(nil, &fakeServerStream{ctx: context.Background()},
				&grpc.StreamServerInfo{FullMethod: testMethod},
				func(any, grpc.ServerStream) error { return tc.handler() })
			s.checkRecovered(err, out.String(), tc.expectedCode, tc.expectedMessage, tc.expectedLog)
		})
	}
}

func (s *ServerSuite) checkRecovered(err error, log string, code codes.Code, message string, expectedLog []string) {
	s.T().Helper()

	actual := status.Convert(err)
	s.Equal(code, actual.Code())
	s.Equal(message, actual.Message())
	if len(expectedLog) == 0 {
		s.Empty(log)
	}
	for _, part := range expectedLog {
		s.Contains(log, part)
	}
}

// A panic in one handler fails only that RPC with INTERNAL: a tail open
// meanwhile keeps receiving records, and later RPCs succeed.
func (s *ServerSuite) TestPanicFailsOnlyItsRPC() {
	log, out := newTestLogger()
	str, client := s.startServing(
		func(str Stream) Stream { return panicStream{Stream: str} },
		[]grpc.ServerOption{
			grpc.ChainUnaryInterceptor(UnaryRecoveryInterceptor(log)),
			grpc.ChainStreamInterceptor(StreamRecoveryInterceptor(log)),
		},
	)
	_, err := str.Add(context.Background(), s.newRecords(2))
	s.Require().NoError(err)

	// max_records of 11 sends IDs 1..10; see ReadOffset.
	tail, err := client.ReadOffset(context.Background(), 1, 11, readOffsetWait)
	s.Require().NoError(err)
	s.Equal([]uint64{1, 2}, s.receiveIDs(tail.Records(), 2))

	_, err = client.Add(context.Background(), []stratusv1.InputRecord{{DedupKey: panicKey, RawData: []byte("x")}})
	s.Equal(codes.Internal, status.Code(err))
	s.Equal(internalErrorText, status.Convert(err).Message())

	panicked, err := client.ReadOffset(context.Background(), panicID, 2, readOffsetWait)
	s.Require().NoError(err)
	for range panicked.Records() {
		s.Fail("unexpected record")
	}
	s.Equal(codes.Internal, status.Code(panicked.Err()))
	s.Equal(internalErrorText, status.Convert(panicked.Err()).Message())

	s.Contains(out.String(), "add boom")
	s.Contains(out.String(), "read boom")

	_, err = client.Add(context.Background(), []stratusv1.InputRecord{
		{DedupKey: 1001, RawData: []byte("a")}, {DedupKey: 1002, RawData: []byte("b")},
	})
	s.Require().NoError(err)
	s.Equal([]uint64{3, 4}, s.receiveIDs(tail.Records(), 2))

	info, err := client.GetStreamInfo(context.Background())
	s.Require().NoError(err)
	s.Equal(uint64(4), info.Range.End)
}

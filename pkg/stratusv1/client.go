// Package stratusv1 provides a Go client for the Stratus StreamService gRPC
// API. It exposes its own request and response types so callers do not depend
// on the generated protobuf package.
package stratusv1

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

// Client is a Stratus StreamService client.
type Client struct {
	svc  pb.StreamServiceClient
	conn *grpc.ClientConn // non-nil only when created via Dial; owned by the client.
}

// New wraps an existing gRPC connection. The caller retains ownership of cc and
// is responsible for closing it; Close on the returned client is a no-op.
func New(cc grpc.ClientConnInterface) *Client {
	return &Client{svc: pb.NewStreamServiceClient(cc)}
}

const (
	// streamWindowSize and connWindowSize are the flow-control windows Dial
	// sets. With gRPC's defaults a server sending ReadOffset tails one per
	// connection made more, smaller writes and read a steady flow of window
	// updates; these windows cut that server's CPU by about 40% with 512 tails.
	// A slow reader may buffer up to a window of data per stream and per
	// connection, and fixed windows turn off gRPC's automatic window sizing.
	streamWindowSize = 1 << 20
	connWindowSize   = 8 << 20

	// maxTailBuffer is the most records a Tail buffers for its caller.
	maxTailBuffer = 1024
)

// Dial creates a client connected to the target. The returned client owns the
// connection and must be closed with Close. It sets 1 MiB stream and 8 MiB
// connection flow-control windows; options in opts override them.
func Dial(target string, opts ...grpc.DialOption) (*Client, error) {
	// Later options win, so the caller's come after the defaults.
	all := append([]grpc.DialOption{
		grpc.WithInitialWindowSize(streamWindowSize),
		grpc.WithInitialConnWindowSize(connWindowSize),
	}, opts...)

	conn, err := grpc.NewClient(target, all...)
	if err != nil {
		return nil, err
	}

	return &Client{svc: pb.NewStreamServiceClient(conn), conn: conn}, nil
}

func WithInsecure() grpc.DialOption {
	return grpc.WithTransportCredentials(insecure.NewCredentials())
}

func WithTLS(caFile string) (grpc.DialOption, error) {
	if caFile == "" {
		return grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})), nil
	}

	creds, err := credentials.NewClientTLSFromFile(caFile, "")
	if err != nil {
		return nil, err
	}

	return grpc.WithTransportCredentials(creds), nil
}

// ErrInvalidMaxRecvMsgSize is returned by WithMaxRecvMsgSize for a size of zero
// or less, which would make every response fail.
var ErrInvalidMaxRecvMsgSize = errors.New("stratusv1: max receive message size must be greater than zero")

// WithMaxRecvMsgSize sets the largest response in bytes the client accepts on
// every call, in place of gRPC's 4 MiB default. Set it to at least the
// server's grpc_max_recv_msg_size + 10 bytes: a read returns a record with its
// ID in place of its dedup key, up to 10 bytes larger than the Add that wrote
// it. A smaller limit fails with codes.ResourceExhausted on such a record, and
// ReadOffset sends it in a message of its own, so a tail cannot get past it.
// It returns ErrInvalidMaxRecvMsgSize for a size of zero or less.
func WithMaxRecvMsgSize(size int) (grpc.DialOption, error) {
	if size <= 0 {
		return nil, ErrInvalidMaxRecvMsgSize
	}

	return grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(size)), nil
}

func WithToken(token string) grpc.DialOption {
	return grpc.WithPerRPCCredentials(tokenCredentials{token: token})
}

type tokenCredentials struct {
	token string
}

func (c tokenCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + c.token}, nil
}

func (tokenCredentials) RequireTransportSecurity() bool { return false }

// CallOption sets an option of one call.
type CallOption func(*callOptions)

type callOptions struct {
	topic string
}

// WithTopic makes a call act on the topic name: a separate stream with its own
// records, IDs and dedup keys. A name is at most 127 bytes. Without it, or with
// an empty name, a call acts on the server's default stream. The first Add to a
// topic creates it, up to the server's max_topics (codes.ResourceExhausted);
// every other call fails with codes.NotFound on a topic that does not exist.
func WithTopic(name string) CallOption {
	return func(o *callOptions) { o.topic = name }
}

// topicOf returns the topic opts select.
func topicOf(opts []CallOption) string {
	var o callOptions
	for _, opt := range opts {
		opt(&o)
	}

	return o.topic
}

// Close closes the underlying connection when the client owns it (created via
// Dial). It is a no-op for clients created with New.
func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}

	return c.conn.Close()
}

// Add appends records to the stream and reports the assigned range along with
// the number of records dropped as duplicates.
func (c *Client) Add(ctx context.Context, records []InputRecord, opts ...CallOption) (AddResult, error) {
	resp, err := c.svc.Add(ctx, &pb.AddRequest{Records: toProtoInputRecords(records), Topic: topicOf(opts)})
	if err != nil {
		return AddResult{}, err
	}

	return AddResult{
		AddedRecords:     fromProtoRange(resp.GetAddedRecords()),
		StreamRecords:    fromProtoRange(resp.GetStreamRecords()),
		DuplicateRecords: resp.GetDuplicateRecords(),
	}, nil
}

// ReadRange returns records with IDs in the inclusive range [startID, endID],
// trimmed to the stream. Both IDs must be non-zero, and the trimmed range must
// hold at most the server's max_range_records (default 128); otherwise it fails
// with codes.InvalidArgument. A non-positive timeout leaves the read bounded
// only by ctx.
func (c *Client) ReadRange(
	ctx context.Context, startID, endID uint64, timeout time.Duration, opts ...CallOption,
) ([]OutputRecord, error) {
	resp, err := c.svc.ReadRange(ctx, &pb.ReadRangeRequest{
		StartId: startID,
		EndId:   endID,
		Timeout: toProtoDuration(timeout),
		Topic:   topicOf(opts),
	})
	if err != nil {
		return nil, err
	}

	return fromProtoOutputRecords(resp.GetRecords()), nil
}

// FindByTime returns one page of the records written from start to end, both
// included, in ID order; a zero end means every record since start. The first
// call passes an empty token. While TimePage.NextToken is not empty, pass it
// with the same start, end and topic to get the next page. The first call fixes
// the last record, so records added between pages are not returned.
//
// It fails with codes.InvalidArgument for a zero start, an end before start, or
// a token of another request, and with codes.OutOfRange when records the next
// page starts from were deleted since the last one.
func (c *Client) FindByTime(ctx context.Context, start, end time.Time, token string, opts ...CallOption) (TimePage, error) {
	resp, err := c.svc.FindByTime(ctx, &pb.FindByTimeRequest{
		Start: toProtoTime(start),
		End:   toProtoTime(end),
		Token: token,
		Topic: topicOf(opts),
	})
	if err != nil {
		return TimePage{}, err
	}

	return TimePage{
		Records:   fromProtoTimedRecords(resp.GetRecords()),
		NextToken: resp.GetNextToken(),
	}, nil
}

// Tail is an open ReadOffset or ReadGroup read. Records delivers its records; once that
// channel is closed, Err reports why the read ended.
type Tail struct {
	records <-chan OutputRecord
	err     error
}

// Records returns the channel the read's records arrive on. It is closed when
// the read ends.
func (t *Tail) Records() <-chan OutputRecord { return t.records }

// Err returns the error that ended the read: a gRPC status error from the
// server, such as UNAVAILABLE when it shut down, or ctx's error when ctx was
// canceled. It is nil when the server ended the read normally, after sending
// what was asked or at its timeout. Call it only after Records is closed.
func (t *Tail) Err() error { return t.err }

// ReadOffset reads up to maxRecords records starting at startID. A
// non-positive timeout leaves the read bounded only by ctx. Tail.Records
// buffers at most 1024 records; read it while records arrive, and cancel ctx to
// stop early. Once it is closed, Tail.Err reports why the read ended.
func (c *Client) ReadOffset(
	ctx context.Context, startID, maxRecords uint64, timeout time.Duration, opts ...CallOption,
) (*Tail, error) {
	resp, err := c.svc.ReadOffset(ctx, &pb.ReadOffsetRequest{
		StartId:    startID,
		MaxRecords: maxRecords,
		Timeout:    toProtoDuration(timeout),
		Topic:      topicOf(opts),
	})
	if err != nil {
		return nil, err
	}

	return newTail(resp, maxRecords), nil
}

// newTail reads resp into a Tail that buffers up to maxRecords records, at most
// maxTailBuffer.
func newTail(resp grpc.ServerStreamingClient[pb.ReadResponse], maxRecords uint64) *Tail {
	// Sizing the buffer by maxRecords allocated it all before the first record
	// arrived: 32 B per record, so 3.2 GB for 100M, and a panic for larger
	// values. When the caller falls behind, gRPC flow control slows the server.
	out := make(chan OutputRecord, min(maxRecords, maxTailBuffer))
	tail := &Tail{records: out}
	go func() {
		// err is set before out is closed, so a caller that has seen Records
		// closed reads it safely.
		defer close(out)
		tail.err = receiveTail(resp, out)
	}()

	return tail
}

// receiveTail sends the records of resp to out until the read ends, and
// returns why it ended: nil when the server ended it normally.
func receiveTail(resp grpc.ServerStreamingClient[pb.ReadResponse], out chan<- OutputRecord) error {
	ctx := resp.Context()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		msg, err := resp.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}

		for _, r := range msg.GetRecords() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case out <- OutputRecord{ID: r.GetId(), RawData: r.GetRawData()}:
			}
		}
	}
}

// ReconcileCache rebuilds the in-memory cache from the persisted stream and
// reports the range of IDs it now holds.
func (c *Client) ReconcileCache(ctx context.Context, opts ...CallOption) (Range, error) {
	resp, err := c.svc.ReconcileCache(ctx, &pb.ReconcileCacheRequest{Topic: topicOf(opts)})
	if err != nil {
		return Range{}, err
	}

	return fromProtoRange(resp.GetRange()), nil
}

// GetStreamInfo returns the current state of the stream.
func (c *Client) GetStreamInfo(ctx context.Context, opts ...CallOption) (StreamInfo, error) {
	resp, err := c.svc.GetStreamInfo(ctx, &pb.GetStreamInfoRequest{Topic: topicOf(opts)})
	if err != nil {
		return StreamInfo{}, err
	}

	return fromProtoStreamInfo(resp.GetInfo()), nil
}

// Delete removes records with IDs less than endID, leaving the record at
// endID in the stream, and reports the deleted and remaining ranges.
func (c *Client) Delete(ctx context.Context, endID uint64, opts ...CallOption) (DeleteResult, error) {
	resp, err := c.svc.Delete(ctx, &pb.DeleteRequest{EndId: endID, Topic: topicOf(opts)})
	if err != nil {
		return DeleteResult{}, err
	}

	return DeleteResult{
		DeletedRecords: fromProtoRange(resp.GetDeletedRecords()),
		StreamRecords:  fromProtoRange(resp.GetStreamRecords()),
	}, nil
}

package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	stratusv1 "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
	"github.com/barnowlsnest/stratus/internal/topics"
)

// ErrShuttingDown ends ReadOffset tails and ReadGroup streams once Shutdown is called.
var ErrShuttingDown = errors.New("server: shutting down")

// errBadTimeToken refuses a FindByTime token that cannot be decoded, was made
// for another request, or leads to records outside its time range.
var errBadTimeToken = status.Error(codes.InvalidArgument, "token is not valid for this request")

var (
	readOffsetMinTimeout = 61 * time.Millisecond
	readOffsetMaxTimeout = 24 * time.Hour

	// outputRecordsPool reuses the block+pointer pair built for each ReadOffset
	// and ReadGroup Send. Fanout heap profiles showed toOutputRecords at ~37% of alloc_space.
	outputRecordsPool = sync.Pool{New: func() any { return &outputRecordsBuf{} }}
)

// maxReusedRecords is the largest read slice a ReadOffset tail or a
// ReadGroup stream keeps for its next read. A tail catching up on a long backlog
// drops its slice instead, so it does not hold that much memory for the rest of
// the stream.
const maxReusedRecords = 4096

// maxPooledOutputRecords drops oversized pooled buffers so a catch-up burst
// does not leave multi-megabyte slabs in the pool forever.
const maxPooledOutputRecords = 4096

type outputRecordsBuf struct {
	block []stratusv1.OutputRecord
	out   []*stratusv1.OutputRecord
}

type (
	Stream interface {
		Add(ctx context.Context, records []*storage.Record) (stream.AddResult, error)
		Get(ctx context.Context, fromID, toID uint64, dst []*storage.Record) ([]*storage.Record, error)
		GetBatch(ctx context.Context, fromID, toID uint64, dst []*storage.Record) ([]*storage.Record, error)
		FindByTime(ctx context.Context, start, end time.Time) (stream.TimePage, error)
		NextByTime(ctx context.Context, nextID, endID uint64) (stream.TimePage, error)
		Del(ctx context.Context, upTo uint64) (stream.DelResult, error)
		Info() stream.Info
		// MaxBatchRecords is the most records GetBatch returns.
		MaxBatchRecords() uint64
		FirstID() uint64
		Watch() (wake <-chan struct{}, stop func())
		ReconcileCache(ctx context.Context) error
	}

	// Topics finds the stream and the consumer groups of a topic.
	Topics interface {
		// Get returns topics.ErrNotFound for an unknown topic.
		Get(name string) (Stream, error)
		// GetOrCreate is Get for an Add of records: it creates an unknown topic.
		GetOrCreate(ctx context.Context, name string, records []*storage.Record) (Stream, error)
		// Groups returns topics.ErrNotFound for an unknown topic.
		Groups(name string) (*groups.Groups, error)
		// Names is the name of every topic, sorted.
		Names() []string
		// StopCreating makes GetOrCreate fail for an unknown topic. It must not block.
		StopCreating()
	}

	Server struct {
		stratusv1.UnsafeStreamServiceServer
		topics Topics
		// shutdown is closed by Shutdown; ReadOffset tails and ReadGroup
		// streams watch it.
		shutdown     chan struct{}
		shutdownOnce sync.Once
	}
)

func New(t Topics) *Server {
	return &Server{
		topics:   t,
		shutdown: make(chan struct{}),
	}
}

// Shutdown ends every open ReadOffset tail and ReadGroup stream, and every one
// opened after it, with ErrShuttingDown, and an Add can no longer create a
// topic. Other unary RPCs are not affected. Calling it again does nothing.
// Call it before GracefulStop, which waits for the streams: a tail otherwise runs
// until its own timeout, which can be 24h, and a ReadGroup stream has none.
// GracefulStop lets unary RPCs in progress finish and refuses new ones, acks
// too, so what a consumer has not acked by then is delivered again.
func (s *Server) Shutdown() {
	s.shutdownOnce.Do(func() {
		s.topics.StopCreating()
		close(s.shutdown)
	})
}

// tailDone reports whether a ReadOffset tail ends before its next read, and the
// error it ends with: ErrShuttingDown after Shutdown, nil once it has sent
// what was asked or its timeout has passed.
func (s *Server) tailDone(ctx context.Context, nextID, endID uint64) (stop bool, err error) {
	if s.isShuttingDown() {
		return true, toStatus(ErrShuttingDown)
	}

	return nextID >= endID || ctx.Err() != nil, nil
}

func (s *Server) isShuttingDown() bool {
	select {
	case <-s.shutdown:
		return true
	default:
		return false
	}
}

func (s *Server) Add(ctx context.Context, req *stratusv1.AddRequest) (*stratusv1.AddResponse, error) {
	if len(req.GetRecords()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "no records to add")
	}

	records := toStorageRecords(req.GetRecords())
	str, err := s.topics.GetOrCreate(ctx, req.GetTopic(), records)
	if err != nil {
		return nil, toStatus(err)
	}

	res, err := str.Add(ctx, records)
	if err != nil {
		return nil, toStatus(err)
	}

	return &stratusv1.AddResponse{
		AddedRecords:     toProtoRange(res.AddedRange),
		StreamRecords:    toProtoRange(res.StreamRange),
		DuplicateRecords: res.DedupCount,
	}, nil
}

func (s *Server) ReadRange(ctx context.Context, req *stratusv1.ReadRangeRequest) (*stratusv1.ReadResponse, error) {
	ctx, cancel := withTimeout(ctx, req.GetTimeout())
	defer cancel()

	str, err := s.topics.Get(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	records, err := str.Get(ctx, req.GetStartId(), req.GetEndId(), nil)
	if err != nil {
		return nil, toStatus(err)
	}

	return &stratusv1.ReadResponse{Records: toOutputRecords(records)}, nil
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
			return nil, errBadTimeToken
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

	// The first page's search returns only records in the range; a token's IDs
	// come from the client, which may have changed them.
	if token.NextID > 0 && !allWritten(page.Records, start, end) {
		return nil, errBadTimeToken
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

// lastRequested is the last ID of a read of maxRecords, at least 1, records from
// startID, or the largest ID when there are fewer left.
func lastRequested(startID, maxRecords uint64) uint64 {
	endID := startID + maxRecords - 1
	if endID < startID {
		return ^uint64(0)
	}

	return endID
}

func (s *Server) ReadOffset(req *stratusv1.ReadOffsetRequest, sender grpc.ServerStreamingServer[stratusv1.ReadResponse]) error {
	if req.GetMaxRecords() == 0 {
		return status.Error(codes.InvalidArgument, "max_records must be greater than zero")
	}

	str, err := s.topics.Get(req.GetTopic())
	if err != nil {
		return toStatus(err)
	}

	requested := req.GetTimeout().AsDuration()
	if requested > readOffsetMaxTimeout {
		return status.Error(codes.InvalidArgument, "timeout must not exceed "+readOffsetMaxTimeout.String())
	}

	ctx, cancel := context.WithTimeout(sender.Context(), max(readOffsetMinTimeout, requested))
	defer cancel()

	startID := req.GetStartId()
	endID := lastRequested(startID, req.GetMaxRecords())

	// Watch before the first read so no new record between a read and the wait
	// is missed.
	wake, stopWatching := str.Watch()
	defer stopWatching()

	nextID := startID
	// recs is reused across reads; Send has marshaled the response before it
	// returns, and the response holds payloads, not this slice.
	var recs []*storage.Record
	for {
		// Checked on every pass, not only while waiting: a tail that always has
		// records to read never reaches the wait below, and reads from the cache
		// do not look at ctx.
		if stop, err := s.tailDone(ctx, nextID, endID); stop {
			return err
		}

		firstID := str.FirstID()
		if firstID > 0 && nextID < firstID {
			return toStatus(storage.ErrOutOfBounds)
		}

		// GetBatch bounds each message by record count and payload bytes, so a
		// tail far behind catches up in steps instead of in one oversized message.
		var err error
		recs, err = str.GetBatch(ctx, nextID, endID, recs)
		switch {
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			return nil
		case errors.Is(err, storage.ErrOutOfBounds):
			if firstID > 0 && nextID < firstID {
				return toStatus(err)
			}
		case err != nil:
			return toStatus(err)
		}

		if len(recs) > 0 {
			out, release := borrowOutputRecords(recs)
			// Send blocks while the client's flow-control window is full, and
			// only the stream ending unblocks it, so a tail whose client stops
			// reading does not see Shutdown. The forced stop at shutdown_timeout
			// closes its connection; gRPC allows no safe earlier way out, as Send
			// must not run after the handler returns.
			err := sender.Send(&stratusv1.ReadResponse{Records: out})
			release()
			if err != nil {
				return err
			}
			nextID += uint64(len(recs))
			recs = reuseRecords(recs)
			continue
		}

		select {
		case <-wake:
		case <-ctx.Done():
			return nil
		case <-s.shutdown:
			return toStatus(ErrShuttingDown)
		}
	}
}

func (s *Server) Delete(ctx context.Context, req *stratusv1.DeleteRequest) (*stratusv1.DeleteResponse, error) {
	str, err := s.topics.Get(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	res, err := str.Del(ctx, req.GetEndId())
	if err != nil {
		return nil, toStatus(err)
	}

	return &stratusv1.DeleteResponse{
		DeletedRecords: toProtoRange(res.DeletedRange),
		StreamRecords:  toProtoRange(res.StreamRange),
	}, nil
}

func (s *Server) ReconcileCache(ctx context.Context, req *stratusv1.ReconcileCacheRequest) (*stratusv1.ReconcileCacheResponse, error) {
	str, err := s.topics.Get(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	if err := str.ReconcileCache(ctx); err != nil {
		return nil, toStatus(err)
	}

	i := str.Info()
	streamRange := &stratusv1.Range{
		Start: i.FirstID,
		End:   i.LastID,
	}

	return &stratusv1.ReconcileCacheResponse{
		Range: streamRange,
	}, nil
}

func (s *Server) GetStreamInfo(_ context.Context, req *stratusv1.GetStreamInfoRequest) (*stratusv1.GetStreamInfoResponse, error) {
	str, err := s.topics.Get(req.GetTopic())
	if err != nil {
		return nil, toStatus(err)
	}

	i := str.Info()
	streamRange := &stratusv1.Range{
		Start: i.FirstID,
		End:   i.LastID,
	}

	streamInfo := &stratusv1.StreamInfo{
		Range:           streamRange,
		CachedRecords:   i.CachedRecords,
		FsRecords:       i.FSRecords,
		MaxRangeRecords: i.MaxRangeRecords,
	}

	return &stratusv1.GetStreamInfoResponse{
		Info: streamInfo,
	}, nil
}

func toStorageRecords(in []*stratusv1.InputRecord) []*storage.Record {
	records := make([]*storage.Record, 0, len(in))
	for _, r := range in {
		records = append(records, &storage.Record{
			DedupKey: r.GetDedupKey(),
			Bytes:    r.GetRawData(),
		})
	}

	return records
}

// toOutputRecords converts records into one block of OutputRecords and a list
// pointing into it: two allocations per response instead of one per record
// plus the list. Used by unary ReadRange, where gRPC marshals after the handler
// returns so a pooled buffer cannot be released in the handler.
func toOutputRecords(in []*storage.Record) []*stratusv1.OutputRecord {
	block := make([]stratusv1.OutputRecord, len(in))
	out := make([]*stratusv1.OutputRecord, len(in))
	fillOutputRecords(in, block, out)

	return out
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

// borrowOutputRecords is the pooled form for ReadOffset and ReadGroup. release
// must run after Send returns: Send marshals before it returns, so the buffer is
// then free.
func borrowOutputRecords(in []*storage.Record) (out []*stratusv1.OutputRecord, release func()) {
	buf := outputRecordsPool.Get().(*outputRecordsBuf)
	n := len(in)
	if cap(buf.block) < n {
		buf.block = make([]stratusv1.OutputRecord, n)
		buf.out = make([]*stratusv1.OutputRecord, n)
	} else {
		buf.block = buf.block[:n]
		buf.out = buf.out[:n]
	}
	fillOutputRecords(in, buf.block, buf.out)

	return buf.out, func() {
		for i := range buf.block {
			buf.block[i].RawData = nil
		}
		clear(buf.out)
		buf.block = buf.block[:0]
		buf.out = buf.out[:0]
		if cap(buf.block) > maxPooledOutputRecords {
			return
		}
		outputRecordsPool.Put(buf)
	}
}

func fillOutputRecords(in []*storage.Record, block []stratusv1.OutputRecord, out []*stratusv1.OutputRecord) {
	for i, r := range in {
		block[i].Id = r.ID
		block[i].RawData = r.Bytes
		out[i] = &block[i]
	}
}

// reuseRecords empties recs for the next read, clearing it so it does not keep
// sent records alive, or drops it when it is larger than maxReusedRecords.
func reuseRecords(recs []*storage.Record) []*storage.Record {
	if cap(recs) > maxReusedRecords {
		return nil
	}

	clear(recs)

	return recs[:0]
}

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

// allWritten reports whether every record was written from start to end, both
// included; a zero end has no upper limit. A record from before write times
// were stored has a zero one and never was.
func allWritten(records []*storage.TimedRecord, start, end time.Time) bool {
	for _, r := range records {
		if r.WrittenAt.IsZero() || r.WrittenAt.Before(start) || (!end.IsZero() && r.WrittenAt.After(end)) {
			return false
		}
	}

	return true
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

func toProtoRange(r stream.Range) *stratusv1.Range {
	return &stratusv1.Range{
		Start: r.First(),
		End:   r.Last(),
	}
}

func withTimeout(ctx context.Context, d *durationpb.Duration) (context.Context, context.CancelFunc) {
	if d == nil || d.AsDuration() <= 0 {
		return context.WithCancel(ctx)
	}

	return context.WithTimeout(ctx, d.AsDuration())
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, storage.ErrOutOfBounds),
		errors.Is(err, groups.ErrOutOfRange):
		return status.Error(codes.OutOfRange, err.Error())
	case errors.Is(err, storage.ErrTooLongRangeToRead),
		errors.Is(err, storage.ErrZeroRangeBound),
		errors.Is(err, storage.ErrEmptyRecord),
		errors.Is(err, storage.ErrNilRecord),
		errors.Is(err, storage.ErrEmptyDedupKey),
		errors.Is(err, topics.ErrNameTooLong),
		errors.Is(err, wal.ErrRecordTooLarge),
		errors.Is(err, groups.ErrBadName),
		errors.Is(err, groups.ErrBadMember),
		errors.Is(err, groups.ErrNoIDs),
		errors.Is(err, groups.ErrBadDelay):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, topics.ErrNotFound),
		errors.Is(err, groups.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, topics.ErrLimit),
		errors.Is(err, groups.ErrLimit),
		errors.Is(err, groups.ErrTooManyUnacked):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, groups.ErrAckTimeout):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, groups.ErrHasMembers):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, topics.ErrStopping),
		errors.Is(err, groups.ErrStopped):
		return status.Error(codes.Unavailable, ErrShuttingDown.Error())
	case errors.Is(err, stream.ErrAllSkipped):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, ErrShuttingDown),
		errors.Is(err, stream.ErrFeedStopped),
		errors.Is(err, wal.ErrBroken):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		// The client learns nothing about the server from an error it cannot act
		// on; the recovery interceptors log the cause.
		return &internalError{cause: err}
	}
}

package stratusv1

import (
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

// InputRecord is a record submitted to the stream via Add.
type InputRecord struct {
	// DedupKey identifies the record for deduplication. Records sharing a
	// DedupKey within the server's dedup window are collapsed to one.
	DedupKey uint64
	// RawData is the opaque payload stored for the record.
	RawData []byte
}

// OutputRecord is a record returned from the stream on the read path.
type OutputRecord struct {
	// ID is the LSN assigned by the server when the record was appended.
	ID uint64
	// RawData is the opaque payload of the record.
	RawData []byte
}

// TimedRecord is a record returned by FindByTime.
type TimedRecord struct {
	// ID is the LSN assigned by the server when the record was appended.
	ID uint64
	// WrittenAt is the server's time when it wrote the record, in UTC.
	WrittenAt time.Time
	// RawData is the opaque payload of the record.
	RawData []byte
}

// TimePage is one page of FindByTime.
type TimePage struct {
	// Records are the page's records in ID order.
	Records []TimedRecord
	// NextToken asks for the next page; empty on the last one.
	NextToken string
}

// Range is an inclusive [Start, End] span of record IDs.
type Range struct {
	Start uint64
	End   uint64
}

// AddResult reports the outcome of an Add call.
type AddResult struct {
	// AddedRecords is the range of IDs assigned to newly appended records.
	AddedRecords Range
	// StreamRecords is the range of IDs currently held by the stream.
	StreamRecords Range
	// DuplicateRecords is the number of submitted records dropped as duplicates.
	DuplicateRecords uint64
}

// StreamInfo describes the current state of the stream.
type StreamInfo struct {
	// Range is the range of IDs currently held by the stream.
	Range Range
	// CachedRecords is the number of records held in the in-memory cache.
	CachedRecords uint64
	// FSRecords is the number of records persisted on the filesystem.
	FSRecords uint64
	// MaxRangeRecords is the most records one ReadRange returns.
	MaxRangeRecords uint64
}

// DeleteResult reports the outcome of a Delete call.
type DeleteResult struct {
	// DeletedRecords is the range of IDs removed from the stream.
	DeletedRecords Range
	// StreamRecords is the range of IDs remaining in the stream.
	StreamRecords Range
}

// GroupInfo describes a consumer group.
type GroupInfo struct {
	Name string
	// Position is the last ID the group is done with: every record up to it is
	// acked, removed, or before where the group was started or moved to.
	Position uint64
	// Lag is the number of records after Position not acked, held ones included.
	Lag uint64
	// Held is the number of records the members hold.
	Held uint64
	// Delayed is the number of records waiting out the delay of a nack.
	Delayed uint64
	// AckedAhead is the number of records beyond Position that are acked.
	AckedAhead uint64
	Members    uint64
	// RemovedRecords is the number of records removed from the topic before the
	// group acked them.
	RemovedRecords uint64
}

func toProtoInputRecords(in []InputRecord) []*pb.InputRecord {
	out := make([]*pb.InputRecord, 0, len(in))
	for _, r := range in {
		out = append(out, &pb.InputRecord{
			DedupKey: r.DedupKey,
			RawData:  r.RawData,
		})
	}

	return out
}

func fromProtoOutputRecords(in []*pb.OutputRecord) []OutputRecord {
	out := make([]OutputRecord, 0, len(in))
	for _, r := range in {
		out = append(out, OutputRecord{
			ID:      r.GetId(),
			RawData: r.GetRawData(),
		})
	}

	return out
}

func fromProtoTimedRecords(in []*pb.TimedRecord) []TimedRecord {
	out := make([]TimedRecord, 0, len(in))
	for _, r := range in {
		out = append(out, TimedRecord{
			ID:        r.GetId(),
			WrittenAt: r.GetWrittenAt().AsTime(),
			RawData:   r.GetRawData(),
		})
	}

	return out
}

func fromProtoGroups(in []*pb.GroupInfo) []GroupInfo {
	out := make([]GroupInfo, 0, len(in))
	for _, g := range in {
		out = append(out, GroupInfo{
			Name:           g.GetName(),
			Position:       g.GetPosition(),
			Lag:            g.GetLag(),
			Held:           g.GetHeld(),
			Delayed:        g.GetDelayed(),
			AckedAhead:     g.GetAckedAhead(),
			Members:        g.GetMembers(),
			RemovedRecords: g.GetRemovedRecords(),
		})
	}

	return out
}

// toProtoTime leaves the field unset for a zero time.
func toProtoTime(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}

	return timestamppb.New(t)
}

func fromProtoStreamInfo(i *pb.StreamInfo) StreamInfo {
	return StreamInfo{
		Range:           fromProtoRange(i.GetRange()),
		CachedRecords:   i.GetCachedRecords(),
		FSRecords:       i.GetFsRecords(),
		MaxRangeRecords: i.GetMaxRangeRecords(),
	}
}

func fromProtoRange(r *pb.Range) Range {
	return Range{
		Start: r.GetStart(),
		End:   r.GetEnd(),
	}
}

func toProtoDuration(d time.Duration) *durationpb.Duration {
	if d <= 0 {
		return nil
	}

	return durationpb.New(d)
}

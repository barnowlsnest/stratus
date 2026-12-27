package stream

import (
	"context"
	"time"

	"github.com/barnowlsnest/stratus/internal/storage"
)

// TimePage is one page of the records written in a time range.
type TimePage struct {
	Records []*storage.TimedRecord
	// NextID is the first record of the next page, and EndID the last record of
	// the whole read. NextID is 0 on the last page.
	NextID uint64
	EndID  uint64
}

// FindByTime returns the first page of the records written from start to end,
// both included, up to the last readable record; a zero end has no upper limit.
// The page is empty when there are none. It reads from the WAL, because cached
// records do not hold their write time.
func (s *Stream) FindByTime(ctx context.Context, start, end time.Time) (TimePage, error) {
	from, to, err := s.storage.FindTimeRange(ctx, s.firstID.Load(), s.lastCached.Load(), start, end)
	if err != nil || from == 0 {
		return TimePage{}, err
	}

	return s.timePage(ctx, Range{first: from, last: to}, false)
}

// NextByTime returns the page that starts at nextID of a read that ends at
// endID, both from an earlier page. It returns storage.ErrOutOfBounds when
// nextID was deleted since, or when endID is not in the stream.
func (s *Stream) NextByTime(ctx context.Context, nextID, endID uint64) (TimePage, error) {
	if endID > s.lastCached.Load() {
		return TimePage{}, storage.ErrOutOfBounds
	}

	return s.timePage(ctx, Range{first: nextID, last: endID}, true)
}

// timePage reads the records of ids until the page holds the storage's max
// range records or maxReadBytes; it always takes at least one record.
func (s *Stream) timePage(ctx context.Context, ids Range, resumed bool) (TimePage, error) {
	page := TimePage{EndID: ids.last}
	budget := readBudget{limit: s.maxReadBytes}
	limit := s.storage.MaxRangeRecords()

	err := s.storage.ReadTimed(ctx, ids.first, ids.last, resumed, func(r *storage.TimedRecord) bool {
		if uint64(len(page.Records)) >= limit || !budget.take(len(r.Bytes)+writtenAtOverhead) {
			page.NextID = r.ID

			return false
		}
		page.Records = append(page.Records, r)

		return true
	})
	if err != nil {
		return TimePage{}, err
	}

	return page, nil
}

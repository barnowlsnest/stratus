package storage

import (
	"bytes"
	"context"
	"errors"
	"time"
)

// errStopScan ends a scan early. It never leaves the package.
var errStopScan = errors.New("storage: stop scan")

// firstWrittenSince returns the first ID in [from, last] written at or after t,
// or last+1 when none was, with a binary search: write times never go back as
// record IDs go up (see writeClock). from must be above legacyLast. An ID
// deleted meanwhile has no write time, so the search moves on above it; the ID
// it returns may itself have been deleted since its time was read.
func (s *Storage) firstWrittenSince(ctx context.Context, from, last uint64, t time.Time) (uint64, error) {
	lo, hi := from, last+1
	for lo < hi {
		mid := lo + (hi-lo)/2

		writtenAt, err := s.writtenAt(ctx, mid)
		if err != nil {
			return 0, err
		}

		if writtenAt.Before(t) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo, nil
}

// FindTimeRange returns the IDs of the first and last records in [first, last]
// written from start to end, both included, or 0-0 when there are none. A zero
// end has no upper limit. Records from before the header existed have no write
// time and are never found.
func (s *Storage) FindTimeRange(ctx context.Context, first, last uint64, start, end time.Time) (from, to uint64, err error) {
	lowest := max(first, s.legacyLast+1)
	if lowest > last {
		return 0, 0, nil
	}

	from, err = s.firstWrittenSince(ctx, lowest, last, start)
	if err != nil {
		return 0, 0, err
	}

	to = last
	if !end.IsZero() {
		// Write times are whole nanoseconds, so the first record after end is
		// the first at or after the next one.
		after, err := s.firstWrittenSince(ctx, from, last, end.Add(time.Nanosecond))
		if err != nil {
			return 0, 0, err
		}
		to = after - 1
	}

	if from > to {
		return 0, 0, nil
	}

	return from, to, nil
}

// ReadTimed passes the records of [fromID, toID] with their write times to take
// in ID order, until take returns false. It returns ErrOutOfBounds when a
// record after the first one passed was deleted, instead of leaving it out.
// With resumed set, fromID continues an earlier read, so the same goes for
// fromID itself; otherwise the read starts at the first record still there.
func (s *Storage) ReadTimed(ctx context.Context, fromID, toID uint64, resumed bool, take func(*TimedRecord) bool) error {
	next := fromID
	err := s.scan(ctx, fromID, toID, func(lsn uint64, payload []byte) error {
		if resumed && lsn != next {
			return ErrOutOfBounds
		}

		r, writtenAt, err := s.decode(lsn, payload)
		if err != nil {
			return err
		}
		r.Bytes = bytes.Clone(r.Bytes)

		if !take(&TimedRecord{Record: *r, WrittenAt: writtenAt}) {
			return errStopScan
		}
		next, resumed = lsn+1, true

		return nil
	})

	switch {
	case errors.Is(err, errStopScan):
		return nil
	case err != nil:
		return err
	case resumed && next <= toID:
		// Every record from next to toID was deleted.
		return ErrOutOfBounds
	default:
		return nil
	}
}

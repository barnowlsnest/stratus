package stream

import (
	"context"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"
)

// halfwayCtx is canceled as soon as the WAL has removed its first files, as
// when a client goes away in the middle of a Del.
type halfwayCtx struct {
	context.Context
	wal *wal.WAL
}

func (c halfwayCtx) Err() error {
	if c.wal.FirstLSN() > 1 {
		return context.Canceled
	}

	return nil
}

// A Del that finishes while another Del or a ReconcileCache is between reading
// the WAL's first ID and storing it is not undone: the first ID never goes back
// to a deleted record.
func (s *LifecycleSuite) TestFirstIDNeverGoesBack() {
	ctx := context.Background()
	tests := []struct {
		name string
		call func(str *Stream) error
	}{
		{name: "Del", call: func(str *Stream) error {
			_, err := str.Del(ctx, 4)
			return err
		}},
		{name: "ReconcileCache", call: func(str *Stream) error { return str.ReconcileCache(ctx) }},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.newFixture(12, 1)
			s.startAsync(ctx, f.stream)
			s.Require().NoError(f.stream.WaitForStart(ctx, lifeTimeout))
			f.stream.beforeRaise = func() {
				f.stream.beforeRaise = nil
				_, err := f.stream.Del(ctx, 10)
				s.Require().NoError(err)
			}

			s.Require().NoError(tc.call(f.stream))

			first, last := f.stream.ReadableRange()
			s.Equal([2]uint64{10, 12}, [2]uint64{first, last})
			records, err := f.stream.Get(ctx, first, last, nil)
			s.NoError(err)
			s.Len(records, 3)
		})
	}
}

// A Del cut short after it removed some records returns the error, and the
// stream starts at the first record left: the removed ones are out of the
// cache, and the tails are woken.
func (s *LifecycleSuite) TestDelCutShort() {
	ctx := context.Background()
	// A few records per file, so removing files does not reach record 9.
	f := s.newFixture(12, 1, wal.WithMaxSegmentSize(150))
	wake, stop := f.stream.Watch()
	defer stop()
	s.startAsync(ctx, f.stream)
	// The feed starts with the last record again, which wakes the tails once.
	select {
	case <-wake:
	case <-time.After(lifeTimeout):
		s.FailNow("the feed did not start")
	}

	_, err := f.stream.Del(halfwayCtx{Context: ctx, wal: f.wal}, 9)
	s.Require().ErrorIs(err, context.Canceled)

	inWAL, _ := f.storage.Range()
	s.Require().Greater(inWAL, uint64(1))
	s.Require().Less(inWAL, uint64(9))
	first, last := f.stream.ReadableRange()
	s.Equal([2]uint64{inWAL, 12}, [2]uint64{first, last})
	s.Equal(last-first+1, f.stream.Info().CachedRecords)
	s.Len(wake, 1)

	records, err := f.stream.Get(ctx, first, last, nil)
	s.NoError(err)
	s.Len(records, int(last-first+1))
}

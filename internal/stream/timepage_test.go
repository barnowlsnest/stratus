package stream_test

import (
	"context"
	"time"

	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

// pageIDs reads every page from start on and returns the IDs of each.
func (s *StreamSuite) pageIDs(str *stream.Stream, start time.Time) [][]uint64 {
	s.T().Helper()

	var pages [][]uint64
	page, err := str.FindByTime(context.Background(), start, time.Time{})
	for {
		s.Require().NoError(err)
		ids := make([]uint64, 0, len(page.Records))
		for _, r := range page.Records {
			ids = append(ids, r.ID)
		}
		pages = append(pages, ids)
		if page.NextID == 0 {
			return pages
		}
		page, err = str.NextByTime(context.Background(), page.NextID, page.EndID)
	}
}

// Pages end at the record limit or the byte limit, whichever comes first, hold
// at least one record, and together hold every record once, although all of
// them share one write time.
func (s *StreamSuite) TestTimePages() {
	tests := []struct {
		name         string
		payload      int
		maxRange     uint64
		maxReadBytes int
		expected     [][]uint64
	}{
		{name: "one page", payload: 10, expected: [][]uint64{{1, 2, 3, 4, 5}}},
		{name: "exactly full page", payload: 10, maxRange: 5, expected: [][]uint64{{1, 2, 3, 4, 5}}},
		{name: "record limit", payload: 10, maxRange: 2, expected: [][]uint64{{1, 2}, {3, 4}, {5}}},
		// Each record counts as 100 bytes: 66 of payload, 20 of overhead and 14
		// of write time, without which three would fit.
		{name: "byte limit", payload: 66, maxReadBytes: 260, expected: [][]uint64{{1, 2}, {3, 4}, {5}}},
		{name: "records over the byte limit", payload: 300, maxReadBytes: 200, expected: [][]uint64{{1}, {2}, {3}, {4}, {5}}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			records := s.newRecords(5)
			for _, r := range records {
				r.Bytes = make([]byte, tc.payload)
			}
			str := s.startWith(startConfig{
				preload: records, capacity: 16, buffer: 1, maxRange: tc.maxRange, maxReadBytes: tc.maxReadBytes,
			})

			s.Equal(tc.expected, s.pageIDs(str.stream, time.Unix(0, 0)))
		})
	}
}

// Like every read, a search by time stops at the last cached record, and a
// later page cannot go past it.
func (s *StreamSuite) TestTimePagesStopAtLastCached() {
	str := s.start(3)
	str.stream.Stop(context.Background())
	_, err := str.storage.Write(context.Background(), s.newRecords(2))
	s.Require().NoError(err)

	s.Equal([][]uint64{{1, 2, 3}}, s.pageIDs(str.stream, time.Unix(0, 0)))

	_, err = str.stream.NextByTime(context.Background(), 1, 4)
	s.ErrorIs(err, storage.ErrOutOfBounds)
}

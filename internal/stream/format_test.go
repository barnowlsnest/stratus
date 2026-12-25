package stream_test

import (
	"bytes"
	"context"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

// The live feed starts at the WAL's last record, which Start has already read
// while loading the cache: a bad header there makes Start return the error
// instead of starting a feed that would stop on it.
func (s *StreamSuite) TestStartFailsOnBadLastRecord() {
	tests := []struct {
		name      string
		cacheSize int
	}{
		{name: "newest record loaded", cacheSize: 1},
		{name: "every record loaded", cacheSize: 0},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			w, _, err := wal.Open(dir)
			s.Require().NoError(err)
			s.T().Cleanup(func() { _ = w.Close() })

			st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
			s.Require().NoError(err)
			_, err = st.Write(context.Background(), s.newRecords(2))
			s.Require().NoError(err)
			_, err = w.Append(context.Background(), []byte("no header"))
			s.Require().NoError(err)

			str, err := stream.New(
				stream.WithStorage(st),
				stream.WithCache(ring.New[storage.Record](16)),
				stream.WithCacheSize(tc.cacheSize),
			)
			s.Require().NoError(err)

			done := make(chan error, 1)
			go func() { done <- str.Start(context.Background()) }()

			select {
			case actual := <-done:
				s.Require().ErrorIs(actual, storage.ErrBadRecordHeader)
				s.False(str.IsStarted())
			case <-time.After(startTimeout):
				s.Fail("Start did not return")
			}
		})
	}
}

// Records added while a tail waits reach it through the live feed with their
// original bytes, including ones that look like a stored header.
func (s *StreamSuite) TestTailGetsOriginalBytes() {
	header := []byte{1, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 1, 'x'}

	tests := []struct {
		name     string
		payloads [][]byte
	}{
		{name: "text", payloads: [][]byte{[]byte("a"), []byte("bb")}},
		{name: "zero bytes", payloads: [][]byte{make([]byte, 17), make([]byte, 64)}},
		{name: "looks like a header", payloads: [][]byte{header, bytes.Repeat(header, 3)}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := s.start(0)
			wake, stop := str.stream.Watch()
			defer stop()

			records := make([]*storage.Record, 0, len(tc.payloads))
			for _, payload := range tc.payloads {
				s.nextKey++
				records = append(records, &storage.Record{DedupKey: s.nextKey, Bytes: payload})
			}

			added, err := str.stream.Add(context.Background(), records)
			s.Require().NoError(err)

			select {
			case <-wake:
			case <-time.After(startTimeout):
				s.Fail("tail was not woken")
			}

			batch, err := str.stream.GetBatch(context.Background(), added.AddedRange.First(), added.AddedRange.Last(), nil)
			s.Require().NoError(err)

			actual := make([][]byte, 0, len(batch))
			for _, r := range batch {
				actual = append(actual, r.Bytes)
			}
			s.Equal(tc.payloads, actual)
		})
	}
}

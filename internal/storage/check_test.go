package storage_test

import (
	"context"
	"time"

	"github.com/barnowlsnest/go-wallib/pkg/wal"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
)

// CheckRecords refuses exactly what Write refuses, up to the byte at the WAL's
// max record size.
func (s *StorageSuite) TestCheckRecordsMatchesWrite() {
	const maxSize = 200

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir, wal.WithMaxRecordSize(maxSize))
	s.Require().NoError(err)
	defer func() { _ = w.Close() }()
	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir),
		storage.WithDeduplicator(dedup.New(time.Minute)))
	s.Require().NoError(err)

	refused := 0
	for size := range maxSize + 1 {
		records := []*storage.Record{{DedupKey: uint64(size) + 1, Bytes: make([]byte, size)}}
		_, expected := st.Write(context.Background(), records)
		actual := storage.CheckRecords(records, maxSize)
		s.Equal(expected, actual, "payload of %d bytes", size)
		if actual != nil {
			refused++
		}
	}
	s.Greater(refused, 1)
	s.Less(refused, maxSize)
}

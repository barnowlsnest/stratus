package stream

import (
	"context"
	"sync"
	"testing"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/require"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
)

// The cache and buffer sizes are the server's defaults.
const (
	benchRecords   = 5000
	benchCacheSize = 4096
	benchBuffer    = 1024
	benchBatch     = 64
)

// newBenchStream starts a stream over benchRecords records of 100 bytes, so
// the newest benchCacheSize of them are cached.
func newBenchStream(b *testing.B) *Stream {
	b.Helper()

	dir := b.TempDir()
	w, _, err := wal.Open(dir)
	require.NoError(b, err)
	st, err := storage.New(context.Background(), storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(0)))
	require.NoError(b, err)

	records := make([]*storage.Record, benchRecords)
	for i := range records {
		records[i] = &storage.Record{DedupKey: uint64(i + 1), Bytes: make([]byte, 100)}
	}
	_, err = st.Write(context.Background(), records)
	require.NoError(b, err)

	str, err := New(
		WithStorage(st),
		WithCache(ring.New[storage.Record](benchCacheSize)),
		WithCacheSize(benchCacheSize),
		WithSubscriberBuffer(benchBuffer),
	)
	require.NoError(b, err)

	var wg sync.WaitGroup
	wg.Go(func() { _ = str.Start(context.Background()) })
	require.NoError(b, str.WaitForStart(context.Background(), lifeTimeout))
	b.Cleanup(func() {
		str.Stop(context.Background())
		wg.Wait()
		_ = w.Close()
	})

	return str
}

// BenchmarkGetBatch reads 64 cached records from every CPU, as many tails do.
func BenchmarkGetBatch(b *testing.B) {
	for _, bc := range []struct {
		name   string
		behind uint64
	}{
		{name: "tail=caught-up", behind: benchBatch},
		{name: "tail=2000-behind", behind: 2000},
	} {
		b.Run(bc.name, func(b *testing.B) {
			str := newBenchStream(b)
			from := str.lastCached.Load() - bc.behind + 1
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				dst := make([]*storage.Record, 0, benchBatch)
				for pb.Next() {
					var err error
					dst, err = str.GetBatch(context.Background(), from, from+benchBatch-1, dst[:0])
					if err != nil || len(dst) != benchBatch {
						b.Errorf("read %d records: %v", len(dst), err)

						return
					}
				}
			})
		})
	}
}

// BenchmarkCacheBatch caches 64 new records, as the cache-fill loop does.
func BenchmarkCacheBatch(b *testing.B) {
	str := newBenchStream(b)
	id := str.lastCached.Load()
	batch := make([]*storage.Record, benchBatch)
	for i := range batch {
		batch[i] = &storage.Record{}
	}
	b.ReportAllocs()
	for b.Loop() {
		for _, record := range batch {
			id++
			record.ID = id
		}
		str.cacheBatch(batch)
	}
}

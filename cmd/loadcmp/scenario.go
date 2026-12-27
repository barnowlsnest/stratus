package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

const (
	liveBatch    = 64
	liveInterval = 10 * time.Millisecond
	// liveSettle gives the tails time to open before the first write.
	liveSettle = 300 * time.Millisecond

	// catchUpRecords is below the default cache_size, so every read is served
	// from the cache. With a smaller CACHE_SIZE the reads also go to the WAL.
	catchUpRecords = 3000
)

var errWrongRecords = errors.New("wrong records")

type (
	// result is what the clients saw. Only the live scenario sets p50 and p99:
	// the time from just before an Add to a tail receiving its records.
	result struct {
		wall time.Duration
		p50  time.Duration
		p99  time.Duration
		msgs uint64
	}

	// span is count records with consecutive IDs from first.
	span struct {
		first uint64
		count uint64
	}

	recordStream interface {
		Recv() (*pb.ReadResponse, error)
	}
)

// live keeps every tail caught up while one writer adds batches at a fixed rate.
func live(ctx context.Context, s *server, cfg *config) (result, error) {
	last, err := s.add(ctx, 1)
	if err != nil {
		return result{}, err
	}

	var begin time.Time
	latencies := make([][]time.Duration, cfg.Tails)
	written := span{first: last + 1, count: uint64(cfg.Adds) * liveBatch} //nolint:gosec // validated positive
	g, ctx := errgroup.WithContext(ctx)
	for i := range cfg.Tails {
		g.Go(func() error {
			return readTail(ctx, s.client(i), written, func(records []*pb.OutputRecord) {
				latencies[i] = append(latencies[i], time.Since(sentAt(records[len(records)-1])))
			})
		})
	}
	g.Go(func() error {
		time.Sleep(liveSettle)
		begin = time.Now()

		return writeLive(ctx, s, cfg.Adds)
	})
	if err := g.Wait(); err != nil {
		return result{}, err
	}

	res := result{wall: time.Since(begin)}
	all := slices.Concat(latencies...)
	slices.Sort(all)
	res.msgs = uint64(len(all))
	res.p50, res.p99 = percentile(all, 50), percentile(all, 99)

	return res, nil
}

func writeLive(ctx context.Context, s *server, adds int) error {
	ticker := time.NewTicker(liveInterval)
	defer ticker.Stop()
	for range adds {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		if _, err := s.add(ctx, liveBatch); err != nil {
			return err
		}
	}

	return nil
}

// catchUp has every tail read the newest records again and again.
func catchUp(ctx context.Context, s *server, cfg *config) (result, error) {
	last, err := s.add(ctx, 1)
	if err != nil {
		return result{}, err
	}

	newest := span{first: last - catchUpRecords + 1, count: catchUpRecords}
	var msgs atomic.Uint64
	begin := time.Now()
	g, ctx := errgroup.WithContext(ctx)
	for i := range cfg.Tails {
		g.Go(func() error {
			for range cfg.Rounds {
				err := readTail(ctx, s.client(i), newest, func([]*pb.OutputRecord) { msgs.Add(1) })
				if err != nil {
					return err
				}
			}

			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return result{}, err
	}

	return result{wall: time.Since(begin), msgs: msgs.Load()}, nil
}

// readTail reads the records of want through one ReadOffset.
func readTail(
	ctx context.Context,
	client pb.StreamServiceClient,
	want span,
	onMessage func([]*pb.OutputRecord),
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := client.ReadOffset(ctx, &pb.ReadOffsetRequest{
		StartId: want.first,
		// A base up to v1.13.0 may send one record fewer than asked, so ask for
		// one more; boundedStream ends the read without waiting for it.
		MaxRecords: want.count + 1,
		Timeout:    durationpb.New(runTimeout),
	})
	if err != nil {
		return fmt.Errorf("read offset: %w", err)
	}

	return checkRecords(&boundedStream{recordStream: stream, left: want.count}, want, onMessage)
}

// boundedStream ends a recordStream once it has returned left records.
type boundedStream struct {
	recordStream
	left uint64
}

func (b *boundedStream) Recv() (*pb.ReadResponse, error) {
	if b.left == 0 {
		return nil, io.EOF
	}

	msg, err := b.recordStream.Recv()
	b.left -= min(b.left, uint64(len(msg.GetRecords())))

	return msg, err
}

// checkRecords reads stream to its end and calls onMessage for each message. It
// fails unless the stream holds exactly the records of want.
func checkRecords(stream recordStream, want span, onMessage func([]*pb.OutputRecord)) error {
	next := want.first
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("receive: %w", err)
		}

		records := msg.GetRecords()
		if len(records) == 0 {
			return fmt.Errorf("%w: empty message, expected ID %d", errWrongRecords, next)
		}
		for _, r := range records {
			if r.GetId() != next {
				return fmt.Errorf("%w: got ID %d, expected %d", errWrongRecords, r.GetId(), next)
			}
			next++
		}
		onMessage(records)
	}
	if got := next - want.first; got != want.count {
		return fmt.Errorf("%w: got %d from ID %d, expected %d", errWrongRecords, got, want.first, want.count)
	}

	return nil
}

// sentAt returns the send time server.add stored in a record.
func sentAt(r *pb.OutputRecord) time.Time {
	return time.Unix(0, int64(binary.LittleEndian.Uint64(r.GetRawData()))) //nolint:gosec // written from an int64
}

// percentile returns the p-th percentile of sorted, or 0 when it is empty.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	return sorted[len(sorted)*p/100]
}

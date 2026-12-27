package tui

import (
	"context"
	"time"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const (
	// tailBatch is how many records a single ReadOffset subscription may carry
	// before the tailer resubscribes. It also sizes the client-side buffer, so
	// it stays modest.
	tailBatch = 512
	// tailTimeout is the server-side lifetime of one subscription.
	tailTimeout = 5 * time.Minute
	// tailRetry is the pause before resubscribing after a failed read,
	// so a stream that rejects the cursor does not spin.
	tailRetry = 500 * time.Millisecond
)

// tailEvent is one live record, or the error that interrupted the tail.
type tailEvent struct {
	record stratusv1.OutputRecord
	err    error
}

// startTail follows topic from startID and emits every record it sees
// until ctx is done. It resubscribes when a subscription ends and rewinds the
// cursor to the first surviving record when the stream is truncated under it.
func startTail(ctx context.Context, client *stratusv1.Client, topic string, startID uint64) <-chan tailEvent {
	events := make(chan tailEvent)

	go func() {
		defer close(events)

		nextID := startID
		if nextID == 0 {
			nextID = 1
		}

		for ctx.Err() == nil {
			err := follow(ctx, client, topic, events, &nextID)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				continue
			}

			// The read failed, most often because a delete left the cursor
			// outside the stream: report it, back off and realign the cursor.
			if !emit(ctx, events, tailEvent{err: err}) || !pause(ctx, tailRetry) {
				return
			}

			nextID = rewind(ctx, client, topic, nextID)
		}
	}()

	return events
}

// follow runs one ReadOffset from *nextID, emits its records, moves *nextID
// past each one, and returns why the read ended: nil after a normal end.
func follow(
	ctx context.Context, client *stratusv1.Client, topic string, events chan<- tailEvent, nextID *uint64,
) error {
	tail, err := client.ReadOffset(ctx, *nextID, tailBatch, tailTimeout, stratusv1.WithTopic(topic))
	if err != nil {
		return err
	}

	for record := range tail.Records() {
		*nextID = record.ID + 1
		if !emit(ctx, events, tailEvent{record: record}) {
			return ctx.Err()
		}
	}

	return tail.Err()
}

func emit(ctx context.Context, events chan<- tailEvent, event tailEvent) bool {
	select {
	case <-ctx.Done():
		return false
	case events <- event:
		return true
	}
}

func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// rewind clamps the cursor to the range the stream currently holds.
func rewind(ctx context.Context, client *stratusv1.Client, topic string, nextID uint64) uint64 {
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()

	info, err := client.GetStreamInfo(callCtx, stratusv1.WithTopic(topic))
	if err != nil {
		return nextID
	}

	if info.Range.Start > nextID {
		return info.Range.Start
	}

	return nextID
}

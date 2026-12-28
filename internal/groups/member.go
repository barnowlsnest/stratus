package groups

import (
	"context"
	"time"
)

// Member is one consumer's place in a group, from Join to Leave. One goroutine
// at a time may use it.
type Member struct {
	group *group
	// wake holds one wake-up, so a change right before the member waits is not
	// missed.
	wake chan struct{}

	// held and ended are guarded by group.mu. held is the records the member
	// holds; ended is why it is no longer in the group, nil while it is.
	held  map[uint64]*pendingRecord
	ended error

	ackTimeout time.Duration
	maxUnacked uint64
}

func (m *Member) wakeUp() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Next waits for records and gives them to the member: the IDs from to to, both
// included, at most limit of them, where 0 counts as 1. The member holds each
// until it is acked, nacked or given back, or the member ends. Its ack timeout
// runs from here, so the time to send them counts. newRecords must deliver a
// wake-up after records were added to the topic or removed from it, as
// stream.Watch does. It returns ErrStopped when stop closes, ctx's error when ctx
// ends, and ErrAckTimeout once the member held a record for too long, even if that
// was noticed before the call.
func (m *Member) Next(ctx context.Context, limit uint64, newRecords, stop <-chan struct{}) (from, to uint64, err error) {
	for {
		// Checked first, so a member that always finds records stops too.
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		case <-stop:
			return 0, 0, ErrStopped
		default:
		}

		from, to, deadline, err := m.take(max(limit, 1))
		if err != nil || from != 0 {
			return from, to, err
		}

		if err := m.wait(ctx, newRecords, stop, deadline); err != nil {
			return 0, 0, err
		}
	}
}

// take gives the member records if there are any. If not, from is 0 and
// deadline is when the group next has to be looked at, zero for never.
func (m *Member) take(limit uint64) (from, to uint64, deadline time.Time, err error) {
	g := m.group
	g.mu.Lock()
	defer g.mu.Unlock()

	_, last := g.update()
	if m.ended != nil {
		return 0, 0, time.Time{}, m.ended
	}

	from, to = g.take(m, last, limit)
	if p, ok := g.deadlines.Peek(); ok {
		deadline = p.deadline
	}

	return from, to, deadline, nil
}

func (m *Member) wait(ctx context.Context, newRecords, stop <-chan struct{}, deadline time.Time) error {
	var expired <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		expired = timer.C
	}

	select {
	case <-m.wake:
	case <-newRecords:
	case <-expired:
	case <-ctx.Done():
		return ctx.Err()
	case <-stop:
		return ErrStopped
	}

	return nil
}

// GiveBack returns records from Next that will not be sent. Call it before
// sending the others, or a slow send keeps them from the other members. The group
// delivers them again, lowest ID first. Those the member no longer holds are left
// alone.
func (m *Member) GiveBack(from, to uint64) {
	g := m.group
	g.mu.Lock()
	defer g.mu.Unlock()

	for id := from; id <= to; id++ {
		if p, ok := g.pending[id]; ok && p.member == m {
			g.release(p)
		}
	}
	g.wakeAll()
}

// Leave takes the member out of the group. What it holds goes to other members.
// Calling it more than once, or after the member ended, does nothing.
func (m *Member) Leave() {
	g := m.group
	g.mu.Lock()
	defer g.mu.Unlock()

	g.end(m, ErrLeft)
	g.wakeAll()
}

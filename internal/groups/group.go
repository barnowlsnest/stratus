package groups

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/tree"
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
)

type (
	// group is one group's state. Fields with pointers come first, so the garbage
	// collector scans less of it.
	group struct {
		// set, name and path never change.
		set  *Groups
		name string
		path string

		// pending to version are guarded by mu.
		pending map[uint64]*pendingRecord
		members map[*Member]struct{}
		// deadlines is a heap of the records in pending, earliest deadline first.
		deadlines *tree.Heap[*pendingRecord]
		acked     []idRange
		// ackedCount is how many IDs acked holds.
		ackedCount uint64
		position   uint64
		// next is where the search for a free record starts: every record
		// between position and next is acked or pending.
		next    uint64
		removed uint64
		// version counts the changes that belong in the file, from 1.
		version uint64

		// saved is the version the file holds, 0 when that is not known. It is
		// guarded by fileMu.
		saved uint64

		// fileMu is held while the file is written or removed. It is taken before
		// mu.
		fileMu sync.Mutex
		mu     sync.Mutex

		// deleted is set with both locks held, so either is enough to read it.
		deleted bool
	}

	// pendingRecord is a record that a member holds, or that waits out the delay
	// of a nack.
	pendingRecord struct {
		// member is nil during a delay.
		member *Member
		// deadline is when the member's ack timeout or the delay ends.
		deadline time.Time
		id       uint64
		// index is the record's place in deadlines.
		index int
	}
)

// newDeadlines returns an empty heap of records, earliest deadline first.
func newDeadlines() *tree.Heap[*pendingRecord] {
	return tree.NewIndexedHeap(
		func(a, b *pendingRecord) bool { return a.deadline.Before(b.deadline) },
		func(p *pendingRecord, i int) { p.index = i },
	)
}

func newGroup(set *Groups, name string, state *fileState) *group {
	return &group{
		set:        set,
		name:       name,
		path:       set.path(name),
		saved:      1,
		version:    1,
		position:   state.Position,
		acked:      state.Acked,
		ackedCount: countIDs(state.Acked),
		removed:    state.Removed,
		next:       state.Position + 1,
		pending:    make(map[uint64]*pendingRecord),
		members:    make(map[*Member]struct{}),
		deadlines:  newDeadlines(),
	}
}

// update brings the group up to date with the clock and the topic, and returns
// the topic's first and last ID. Nothing runs in the background, so every
// operation that depends on either does this first. The caller holds mu.
func (g *group) update() (first, last uint64) {
	first, last = g.set.topicRange()
	g.skipRemoved(first)

	// No one has to be woken for these: the timer of every waiting member is set
	// to the earliest deadline or before it.
	now := time.Now()
	for p, ok := g.deadlines.Peek(); ok && !p.deadline.After(now); p, ok = g.deadlines.Peek() {
		if p.member != nil {
			g.end(p.member, ErrAckTimeout)
		} else {
			g.release(p)
		}
	}

	return first, last
}

// skipRemoved moves the group on to first when the records before it were
// removed from the topic. No member has to be woken: the removal itself wakes
// them (see Member.Next). The change is not written by itself: a restart finds
// the same records gone and counts them again.
func (g *group) skipRemoved(first uint64) {
	if g.position+1 >= first {
		return
	}

	acked, dropped := dropBelow(g.acked, first)
	unacked := first - 1 - g.position - dropped
	for id, p := range g.pending {
		if id < first {
			g.forget(p)
		}
	}
	g.moveTo(first-1, acked)

	if unacked > 0 {
		g.removed += unacked
		g.set.warn("groups: records were removed before the group acked them",
			logger.StringField("dir", g.set.dir),
			logger.StringField("group", g.name),
			logger.Uint64Field("records", unacked),
			logger.Uint64Field("next_id", first))
	}
}

// moveTo sets the position and what is acked beyond it, joining a first range
// that starts right after the position.
func (g *group) moveTo(position uint64, acked []idRange) {
	if len(acked) > 0 && acked[0].From <= position+1 {
		position = acked[0].To
		acked = acked[1:]
	}

	g.position = position
	g.acked = acked
	g.ackedCount = countIDs(acked)
	g.next = max(g.next, position+1)
}

// outstanding is what max unacked limits: records held or waiting out a delay,
// and those acked beyond the position, which the file has to list.
func (g *group) outstanding() uint64 {
	return uint64(len(g.pending)) + g.ackedCount
}

// take gives m the lowest free records, as many consecutive ones as it and the
// group have room for, at most limit. from is 0 when there are none.
func (g *group) take(m *Member, last, limit uint64) (from, to uint64) {
	from = g.firstFree()
	if from > last {
		return 0, 0
	}

	var room uint64
	if used := g.outstanding(); used < g.set.maxUnacked {
		room = g.set.maxUnacked - used
	}
	// The record right after the position is given out even at the limit:
	// nothing else can move the position and make room, so the group would stop
	// for good.
	if room == 0 && from == g.position+1 {
		room = 1
	}
	room = min(room, limit, m.maxUnacked-uint64(len(m.held)))
	if room == 0 {
		return 0, 0
	}

	deadline := time.Now().Add(m.ackTimeout)
	for to = from; ; to++ {
		g.hold(&pendingRecord{id: to, member: m, deadline: deadline})
		if to-from+1 == room || to == last || !g.isFree(to+1) {
			break
		}
	}
	g.next = to + 1

	// When the earliest deadline is now one of these records', waiting members
	// have to set their timers to it: m may be stuck, and no one else would
	// notice the deadline passing.
	if p, ok := g.deadlines.Peek(); ok && from <= p.id && p.id <= to {
		g.wakeAll()
	}

	return from, to
}

func (g *group) firstFree() uint64 {
	for !g.isFree(g.next) {
		if i, ok := g.ackedAt(g.next); ok {
			g.next = g.acked[i].To + 1
		} else {
			g.next++
		}
	}

	return g.next
}

// isFree reports whether a record beyond the position is neither acked nor
// pending.
func (g *group) isFree(id uint64) bool {
	if _, ok := g.pending[id]; ok {
		return false
	}
	_, ok := g.ackedAt(id)

	return !ok
}

func (g *group) ackedAt(id uint64) (index int, ok bool) {
	return slices.BinarySearchFunc(g.acked, id, func(r idRange, id uint64) int {
		if r.From <= id && id <= r.To {
			return 0
		}

		return cmp.Compare(r.From, id)
	})
}

// hold adds a record to pending. The caller wakes the members if the earliest
// deadline changed.
func (g *group) hold(p *pendingRecord) {
	g.pending[p.id] = p
	g.deadlines.Push(p)
	if p.member != nil {
		p.member.held[p.id] = p
	}
}

// forget takes a record out of pending without making it free.
func (g *group) forget(p *pendingRecord) {
	delete(g.pending, p.id)
	g.deadlines.Remove(p.index)
	if p.member != nil {
		delete(p.member.held, p.id)
	}
}

// release makes a pending record free again. The caller wakes the members, unless
// their timers do, and once for all the records it releases: waking them for each
// took a second with 1000 members and 100,000 records.
func (g *group) release(p *pendingRecord) {
	g.forget(p)
	g.next = min(g.next, p.id)
}

// end takes a member out of the group and releases what it holds. Its Next then
// returns err. If it waits there, its own timer ends the wait: that is never set
// later than the first deadline of what it holds.
func (g *group) end(m *Member, err error) {
	if m.ended != nil {
		return
	}

	m.ended = err
	delete(g.members, m)
	for _, p := range m.held {
		g.release(p)
	}
}

func (g *group) wakeAll() {
	for m := range g.members {
		m.wakeUp()
	}
}

// ack marks ids, sorted and without repeats, as processed, and returns once the
// file says so. Once they are marked, the caller's cancellation does not cut the
// write short.
func (g *group) ack(ctx context.Context, ids []uint64) error {
	version, err := g.applyAck(ctx, ids)
	if err != nil {
		return err
	}

	return g.save(version)
}

// applyAck changes the state, all of ids or none, and returns the version the
// file must reach. That is the current one even when ids were all acked before:
// the write of the earlier ack may still be running, or have failed.
func (g *group) applyAck(ctx context.Context, ids []uint64) (version uint64, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// A delete may have come between the lookup and here.
	if g.deleted {
		return 0, ErrNotFound
	}

	_, last := g.update()
	if ids[0] == 0 || ids[len(ids)-1] > last {
		return 0, ErrOutOfRange
	}

	beyond, _ := slices.BinarySearch(ids, g.position+1)
	ids = ids[beyond:]
	acked := addIDs(g.acked, ids)
	if countIDs(acked) == g.ackedCount {
		return g.version, nil
	}

	pending := uint64(len(g.pending))
	for _, id := range ids {
		if _, ok := g.pending[id]; ok {
			pending--
		}
	}

	// An ack of a pending record never adds to what is outstanding, so only
	// acks of records no one holds can be refused.
	ahead := countIDs(acked)
	if acked[0].From == g.position+1 {
		ahead -= acked[0].To - acked[0].From + 1
	}
	if after := pending + ahead; after > g.set.maxUnacked && after > g.outstanding() {
		return 0, ErrTooManyUnacked
	}

	for _, id := range ids {
		if p, ok := g.pending[id]; ok {
			g.forget(p)
		}
	}
	g.moveTo(g.position, acked)
	g.version++
	g.wakeAll()

	return g.version, nil
}

// save writes the file unless it already holds version. Acks that wait here
// for another's write are covered by one write between them.
func (g *group) save(version uint64) error {
	g.fileMu.Lock()
	defer g.fileMu.Unlock()

	if g.deleted {
		return ErrNotFound
	}
	if g.saved >= version {
		return nil
	}

	state, current := g.snapshot()

	return g.write(&state, current)
}

func (g *group) snapshot() (state fileState, version uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.state(), g.version
}

// state is what the file has to hold. acked is replaced, never changed in
// place, so the file may be written from it without mu.
func (g *group) state() fileState {
	return fileState{Version: fileVersion, Position: g.position, Acked: g.acked, Removed: g.removed}
}

// write writes state, which is the group's at version. The caller holds fileMu.
func (g *group) write(state *fileState, version uint64) error {
	// Until the write succeeds the file may hold either state, so the next ack
	// has to write again.
	g.saved = 0
	if err := g.set.writeState(g.path, state); err != nil {
		return fmt.Errorf("save group %q: %w", g.name, err)
	}
	g.saved = version

	return nil
}

// nack gives held records back, to be delivered again after delay. Records no
// member holds are left alone.
func (g *group) nack(ctx context.Context, ids []uint64, delay time.Duration) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	// A delete may have come between the lookup and here.
	if g.deleted {
		return ErrNotFound
	}

	_, last := g.update()
	if ids[0] == 0 || ids[len(ids)-1] > last {
		return ErrOutOfRange
	}

	until := time.Now().Add(delay)
	for _, id := range ids {
		p, ok := g.pending[id]
		if !ok || p.member == nil {
			continue
		}

		if delay == 0 {
			g.release(p)
			continue
		}
		g.forget(p)
		g.hold(&pendingRecord{id: id, deadline: until})
	}
	// The records may be free, the members that held them have room again, and a
	// delay may end before any other deadline.
	g.wakeAll()

	return nil
}

// setPosition makes next the next record to be delivered and forgets every ack
// and delay. The caller holds the set's lock, so no one can join meanwhile.
func (g *group) setPosition(ctx context.Context, next uint64) error {
	g.fileMu.Lock()
	defer g.fileMu.Unlock()
	// Held through the write, so an ack counts either before the move, which
	// then drops it, or after it. There are no members to keep waiting, only
	// streams of ones that timed out and other requests to this group.
	g.mu.Lock()
	defer g.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	first, last := g.update()
	if len(g.members) > 0 {
		return ErrHasMembers
	}
	if next < first || next > last+1 {
		return ErrOutOfRange
	}

	state := fileState{Version: fileVersion, Position: next - 1, Removed: g.removed}
	if err := g.write(&state, g.version+1); err != nil {
		return g.restore(err)
	}

	g.version++
	g.position = state.Position
	g.acked = nil
	g.ackedCount = 0
	g.next = next
	clear(g.pending)
	g.deadlines = newDeadlines()

	return nil
}

// restore writes the current state again after a move or delete failed with err,
// and returns the error to report. The failed change may already be on disk,
// when only the last sync failed, and a restart would then apply it. The caller
// holds fileMu and mu.
func (g *group) restore(err error) error {
	state := g.state()
	if errWrite := g.write(&state, g.version); errWrite != nil {
		return fmt.Errorf("%w; the old state could not be written back, so a restart may still apply the change: %w", err, errWrite)
	}

	return err
}

// remove removes the file. An ack in progress then gets ErrNotFound instead of
// writing the file again. The caller holds the set's lock.
func (g *group) remove(ctx context.Context) error {
	g.fileMu.Lock()
	defer g.fileMu.Unlock()

	g.mu.Lock()
	defer g.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	g.update()
	if len(g.members) > 0 {
		return ErrHasMembers
	}

	if err := g.set.removeFile(g.path); err != nil {
		return g.restore(fmt.Errorf("delete group %q: %w", g.name, err))
	}
	g.deleted = true

	return nil
}

func (g *group) info() Info {
	g.mu.Lock()
	defer g.mu.Unlock()

	_, last := g.update()
	info := Info{
		Name:       g.name,
		Position:   g.position,
		AckedAhead: g.ackedCount,
		Members:    len(g.members),
		Removed:    g.removed,
	}
	// Right after a restart the topic may not have made its last records
	// readable yet, so last can be behind what was acked. Lag may be too low
	// then; the server serves no one before they are readable.
	if done := g.position + g.ackedCount; last > done {
		info.Lag = last - done
	}
	for m := range g.members {
		info.Held += uint64(len(m.held))
	}
	info.Delayed = uint64(len(g.pending)) - info.Held

	return info
}

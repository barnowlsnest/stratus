package groups

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/stretchr/testify/suite"
)

const (
	workers = "workers"
	hold    = 30 * time.Second
	noLimit = math.MaxUint64
	// testWait is how long a test waits, in real time, for what must happen.
	testWait = 5 * time.Second
)

var errDisk = errors.New("disk failed")

type (
	GroupsSuite struct {
		suite.Suite
	}

	// topic stands in for a stream: its range, and the wake-ups Watch gives.
	topic struct {
		mu          sync.Mutex
		first, last uint64
		watchers    []chan struct{}
	}

	// fixture is a Groups in a directory of its own over a topic.
	fixture struct {
		*Groups
		s     *GroupsSuite
		topic *topic
		warns []string
	}
)

func TestGroupsSuite(t *testing.T) {
	suite.Run(t, new(GroupsSuite))
}

func (t *topic) readRange() (first, last uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.first, t.last
}

func (t *topic) set(first, last uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.first, t.last = first, last
	for _, w := range t.watchers {
		select {
		case w <- struct{}{}:
		default:
		}
	}
}

func (t *topic) watch() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()

	w := make(chan struct{}, 1)
	t.watchers = append(t.watchers, w)

	return w
}

// open loads the groups in dir over a topic with records 1 to last.
func (s *GroupsSuite) open(dir string, last uint64, opts ...Option) *fixture {
	s.T().Helper()

	f := &fixture{s: s, topic: &topic{last: last}}
	if last > 0 {
		f.topic.first = 1
	}
	all := append([]Option{WithDir(dir), WithMaxGroups(4), WithMaxUnacked(100), WithRange(f.topic.readRange)}, opts...)
	set, err := New(all...)
	s.Require().NoError(err)
	set.warn = func(msg string, _ ...logger.Field) { f.warns = append(f.warns, msg) }
	s.Require().NoError(set.Load(last))
	f.Groups = set

	return f
}

// reopen loads the same directory again, as a restart does.
func (f *fixture) reopen() *fixture {
	f.s.T().Helper()

	first, last := f.topic.readRange()
	re := f.s.open(f.dir, last)
	re.topic.set(first, last)

	return re
}

func (f *fixture) join(maxUnacked uint64) *Member {
	f.s.T().Helper()

	m, err := f.Join(context.Background(), workers, 0, maxUnacked, hold)
	f.s.Require().NoError(err)

	return m
}

// takes checks that m is given exactly the records from to to without waiting.
func (f *fixture) takes(m *Member, from, to uint64) {
	f.s.T().Helper()

	actualFrom, actualTo, _, err := m.take(noLimit)
	f.s.Require().NoError(err)
	f.s.Equal([]uint64{from, to}, []uint64{actualFrom, actualTo})
}

func (f *fixture) takesNothing(m *Member) {
	f.s.T().Helper()
	f.takes(m, 0, 0)
}

func (f *fixture) ack(ids ...uint64) {
	f.s.T().Helper()
	f.s.Require().NoError(f.Ack(context.Background(), workers, ids))
}

func (f *fixture) nack(delay time.Duration, ids ...uint64) {
	f.s.T().Helper()
	f.s.Require().NoError(f.Nack(context.Background(), workers, ids, delay))
}

func (f *fixture) info() Info {
	f.s.T().Helper()

	infos := f.List()
	f.s.Require().Len(infos, 1)

	return infos[0]
}

func (f *fixture) position() uint64 {
	f.s.T().Helper()

	return f.info().Position
}

type nextResult struct {
	err      error
	from, to uint64
}

// next runs Next on a goroutine.
func (f *fixture) next(ctx context.Context, m *Member, stop <-chan struct{}) <-chan nextResult {
	results := make(chan nextResult, 1)
	newRecords := f.topic.watch()
	go func() {
		from, to, err := m.Next(ctx, noLimit, newRecords, stop)
		results <- nextResult{from: from, to: to, err: err}
	}()

	return results
}

// inBubble runs f with a fake clock; synctest.Wait returns once every
// goroutine in it waits.
func (s *GroupsSuite) inBubble(f func()) {
	s.T().Helper()

	synctest.Test(s.T(), func(*testing.T) { f() })
}

func (s *GroupsSuite) TestNew() {
	readRange := func() (first, last uint64) { return 0, 0 }
	tests := []struct {
		name     string
		opts     []Option
		expected error
	}{
		{name: "whole", opts: []Option{WithDir("d"), WithRange(readRange), WithMaxUnacked(1)}},
		{name: "no dir", opts: []Option{WithRange(readRange), WithMaxUnacked(1)}, expected: ErrNilOption},
		{name: "no range", opts: []Option{WithDir("d"), WithMaxUnacked(1)}, expected: ErrNilOption},
		{name: "negative max groups", opts: []Option{WithDir("d"), WithRange(readRange), WithMaxUnacked(1), WithMaxGroups(-1)}, expected: ErrBadLimit},
		{name: "zero max unacked", opts: []Option{WithDir("d"), WithRange(readRange), WithMaxUnacked(0)}, expected: ErrBadLimit},
		{name: "negative max unacked", opts: []Option{WithDir("d"), WithRange(readRange), WithMaxUnacked(-1)}, expected: ErrBadLimit},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			_, err := New(tc.opts...)
			s.ErrorIs(err, tc.expected)
		})
	}
}

// A refused join creates nothing.
func (s *GroupsSuite) TestJoinRefused() {
	tests := []struct {
		name       string
		group      string
		startID    uint64
		maxUnacked uint64
		ackTimeout time.Duration
		maxGroups  int
		expected   error
	}{
		{name: "empty name", maxUnacked: 1, ackTimeout: hold, maxGroups: 1, expected: ErrBadName},
		{name: "long name", group: strings.Repeat("n", 128), maxUnacked: 1, ackTimeout: hold, maxGroups: 1, expected: ErrBadName},
		{name: "zero max unacked", group: workers, ackTimeout: hold, maxGroups: 1, expected: ErrBadMember},
		{name: "zero ack timeout", group: workers, maxUnacked: 1, maxGroups: 1, expected: ErrBadMember},
		{name: "negative ack timeout", group: workers, maxUnacked: 1, ackTimeout: -1, maxGroups: 1, expected: ErrBadMember},
		{name: "start before the first", group: workers, startID: 2, maxUnacked: 1, ackTimeout: hold, maxGroups: 1, expected: ErrOutOfRange},
		{name: "start past the next", group: workers, startID: 12, maxUnacked: 1, ackTimeout: hold, maxGroups: 1, expected: ErrOutOfRange},
		{name: "groups off", group: workers, maxUnacked: 1, ackTimeout: hold, expected: ErrLimit},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.open(s.T().TempDir(), 10, WithMaxGroups(tc.maxGroups))
			f.topic.set(3, 10)
			_, err := f.Join(context.Background(), tc.group, tc.startID, tc.maxUnacked, tc.ackTimeout)
			s.Require().ErrorIs(err, tc.expected)
			s.Empty(f.List())
			s.NoDirExists(filepath.Join(f.dir, groupsDir))
		})
	}
}

func (s *GroupsSuite) TestStartID() {
	tests := []struct {
		name         string
		first, last  uint64
		startID      uint64
		expectedFrom uint64
	}{
		{name: "first record", first: 3, last: 5, expectedFrom: 3},
		{name: "given record", first: 3, last: 5, startID: 4, expectedFrom: 4},
		{name: "newest", first: 3, last: 5, startID: 6, expectedFrom: 6},
		{name: "empty topic", expectedFrom: 1},
		{name: "empty topic, newest", startID: 1, expectedFrom: 1},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.open(s.T().TempDir(), tc.last)
			f.topic.set(tc.first, tc.last)
			m, err := f.Join(context.Background(), workers, tc.startID, 1, hold)
			s.Require().NoError(err)
			f.topic.set(max(tc.first, 1), 9)
			f.takes(m, tc.expectedFrom, tc.expectedFrom)
		})
	}
}

// The group's own position counts, not a later member's start ID, even one that
// would be refused for a new group.
func (s *GroupsSuite) TestStartIDIgnoredForExistingGroup() {
	f := s.open(s.T().TempDir(), 5)
	f.join(1).Leave()

	m, err := f.Join(context.Background(), workers, 99, 1, hold)
	s.Require().NoError(err)
	f.takes(m, 1, 1)
}

func (s *GroupsSuite) TestMaxGroups() {
	f := s.open(s.T().TempDir(), 5, WithMaxGroups(1))
	f.join(1)
	f.join(1)

	_, err := f.Join(context.Background(), "other", 0, 1, hold)
	s.ErrorIs(err, ErrLimit)
}

// Members share the records, lowest free ID first, within their own limits.
func (s *GroupsSuite) TestShare() {
	f := s.open(s.T().TempDir(), 6)
	a, b := f.join(3), f.join(3)
	f.takes(a, 1, 3)
	f.takes(b, 4, 6)
	f.takesNothing(a)

	f.topic.set(1, 9)
	f.takesNothing(a)
	f.ack(5, 4)
	s.Equal(uint64(0), f.position())
	f.takes(b, 7, 8)
	f.ack(1, 2, 3, 6)
	s.Equal(uint64(6), f.position())
	f.takes(a, 9, 9)

	s.Equal(Info{Name: workers, Position: 6, Lag: 3, Held: 3, Members: 2}, f.info())
}

// Next gives no more than asked for, so the rest stays free for others.
func (s *GroupsSuite) TestNextLimit() {
	f := s.open(s.T().TempDir(), 9)
	a, b := f.join(9), f.join(9)
	for _, tc := range []struct {
		m                        *Member
		limit                    uint64
		expectedFrom, expectedTo uint64
	}{{a, 3, 1, 3}, {b, 2, 4, 5}, {a, 0, 6, 6}, {b, 99, 7, 9}} {
		from, to, err := tc.m.Next(context.Background(), tc.limit, nil, nil)
		s.Require().NoError(err)
		s.Equal([]uint64{tc.expectedFrom, tc.expectedTo}, []uint64{from, to})
	}
}

// What stops a full group shows: held, delayed and acked ahead add up to the
// limit.
func (s *GroupsSuite) TestInfoOfFullGroup() {
	f := s.open(s.T().TempDir(), 9, WithMaxUnacked(6))
	m := f.join(9)
	f.takes(m, 1, 6)
	f.ack(3, 5, 6)
	f.nack(time.Hour, 2, 4)
	f.takesNothing(m)
	s.Equal(Info{Name: workers, Lag: 6, Held: 1, Delayed: 2, AckedAhead: 3, Members: 1}, f.info())
}

// Just after a delete a stream can report a first ID far past its last one.
func (s *GroupsSuite) TestLastBehindFirst() {
	f := s.open(s.T().TempDir(), 10)
	f.join(1).Leave()
	f.ack(1, 2)
	f.topic.set(8, 0)
	s.Equal(Info{Name: workers, Position: 7, Removed: 5}, f.info())

	m, err := f.Join(context.Background(), "other", 0, 9, hold)
	s.Require().NoError(err)
	f.takesNothing(m)
	f.topic.set(8, 10)
	f.takes(m, 8, 10)
}

// After a restart records can be acked that are not readable yet.
func (s *GroupsSuite) TestLastBehindPosition() {
	f := s.open(s.T().TempDir(), 10)
	f.join(1).Leave()
	f.ack(1, 2, 3, 5)
	re := f.reopen()
	re.topic.set(1, 2)
	s.Equal(Info{Name: workers, Position: 3, AckedAhead: 1}, re.info())
}

// Members that look for records at once never get the same one, and miss none.
func (s *GroupsSuite) TestTakeTogether() {
	const members, each = 32, 10
	f := s.open(s.T().TempDir(), members*each, WithMaxUnacked(members*each))

	var wg sync.WaitGroup
	taken := make(chan uint64, 2*members*each)
	for range members {
		m := f.join(each)
		wg.Go(func() {
			from, to, _, err := m.take(noLimit)
			s.NoError(err)
			for id := from; id <= to; id++ {
				taken <- id
			}
		})
	}
	wg.Wait()
	close(taken)

	seen := make(map[uint64]bool)
	for id := range taken {
		s.False(seen[id], "record %d taken twice", id)
		seen[id] = true
	}
	s.Len(seen, members*each)
}

func (s *GroupsSuite) TestAckRefused() {
	tests := []struct {
		name     string
		group    string
		ids      []uint64
		expected error
	}{
		{name: "no IDs", group: workers, expected: ErrNoIDs},
		{name: "ID 0", group: workers, ids: []uint64{1, 0}, expected: ErrOutOfRange},
		{name: "past the last", group: workers, ids: []uint64{1, 6}, expected: ErrOutOfRange},
		{name: "unknown group", group: "other", ids: []uint64{1}, expected: ErrNotFound},
		{name: "bad name", ids: []uint64{1}, expected: ErrBadName},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.open(s.T().TempDir(), 5)
			f.takes(f.join(1), 1, 1)

			s.Require().ErrorIs(f.Ack(context.Background(), tc.group, tc.ids), tc.expected)
			s.Require().ErrorIs(f.Nack(context.Background(), tc.group, tc.ids, 0), tc.expected)
			s.Equal(uint64(0), f.position())
			s.Equal(uint64(1), f.info().Held)
		})
	}
}

// Acks count whoever holds the record: no one, another member, or no one ever.
func (s *GroupsSuite) TestAckNotHeld() {
	f := s.open(s.T().TempDir(), 5)
	a, b := f.join(1), f.join(1)
	f.takes(a, 1, 1)
	a.Leave()
	f.takes(b, 1, 1)

	f.ack(1)
	s.Equal(uint64(1), f.position())
	s.Equal(uint64(0), f.info().Held)
	f.ack(1)
	f.ack(2, 2)
	f.takes(b, 3, 3)
}

// At the limit nothing new is delivered until acks move the position.
func (s *GroupsSuite) TestMaxUnacked() {
	f := s.open(s.T().TempDir(), 20, WithMaxUnacked(4))
	m := f.join(100)
	f.takes(m, 1, 4)
	f.takesNothing(m)

	f.ack(2, 3, 4)
	f.takesNothing(m)
	f.ack(1)
	f.takes(m, 5, 8)
}

// A delayed record counts towards the limit too.
func (s *GroupsSuite) TestMaxUnackedCountsDelayed() {
	f := s.open(s.T().TempDir(), 20, WithMaxUnacked(2))
	m := f.join(100)
	f.takes(m, 1, 2)
	f.nack(time.Hour, 1, 2)
	f.takesNothing(m)
}

func (s *GroupsSuite) TestAckOfFreeRecordsLimited() {
	f := s.open(s.T().TempDir(), 50, WithMaxUnacked(3))
	m := f.join(1)
	f.takes(m, 1, 1)

	s.Require().ErrorIs(f.Ack(context.Background(), workers, []uint64{3, 5, 7}), ErrTooManyUnacked)
	s.Equal(uint64(50), f.info().Lag)
	f.ack(3, 5)
	s.Require().ErrorIs(f.Ack(context.Background(), workers, []uint64{7}), ErrTooManyUnacked)

	// These join the position, so none has to be kept.
	f.ack(1, 2, 3, 4, 5, 6, 7, 8, 9)
	s.Equal(uint64(9), f.position())
}

// With the limit full of acked records and the one before them free, that one
// is still delivered. Otherwise the group would never move again.
func (s *GroupsSuite) TestFullGroupStillMoves() {
	f := s.open(s.T().TempDir(), 20)
	f.join(1).Leave()
	f.ack(2, 3, 4)

	re := s.open(f.dir, 20, WithMaxUnacked(2))
	m := re.join(10)
	re.takes(m, 1, 1)
	re.takesNothing(m)
	re.ack(1)
	re.takes(m, 5, 6)
}

// An ack of a held record is accepted even when the group is past the limit,
// here because the limit was lowered.
func (s *GroupsSuite) TestAckOfHeldPastLimit() {
	f := s.open(s.T().TempDir(), 9)
	f.join(1).Leave()
	f.ack(3, 5, 7)

	re := s.open(f.dir, 9, WithMaxUnacked(1))
	re.takes(re.join(9), 1, 1)
	re.ack(1)
	s.Equal(uint64(1), re.position())
	s.Require().ErrorIs(re.Ack(context.Background(), workers, []uint64{9}), ErrTooManyUnacked)
}

func (s *GroupsSuite) TestNack() {
	s.inBubble(func() {
		f := s.open(s.T().TempDir(), 5)
		m := f.join(3)
		f.takes(m, 1, 3)

		f.nack(0, 2)
		f.takes(m, 2, 2)

		f.nack(20*time.Second, 2)
		f.takes(m, 4, 4)
		f.ack(1, 3)
		s.Equal(uint64(1), f.position())

		// Nacking it again neither ends nor extends the delay.
		time.Sleep(10 * time.Second)
		f.nack(0, 2)
		f.nack(time.Hour, 2)
		f.takes(m, 5, 5)
		time.Sleep(10*time.Second - 1)
		f.takesNothing(m)
		time.Sleep(time.Nanosecond)
		f.takes(m, 2, 2)

		f.ack(2)
		s.Equal(uint64(3), f.position())
	})
}

func (s *GroupsSuite) TestNackDelayRange() {
	f := s.open(s.T().TempDir(), 5)
	f.takes(f.join(1), 1, 1)

	s.Require().ErrorIs(f.Nack(context.Background(), workers, []uint64{1}, -1), ErrBadDelay)
	s.Require().ErrorIs(f.Nack(context.Background(), workers, []uint64{1}, MaxDelay+1), ErrBadDelay)
	s.Equal(uint64(1), f.info().Held)
	f.nack(MaxDelay, 1)
}

// An ack ends a delay, and a nack does not undo an ack.
func (s *GroupsSuite) TestAckAndNackOfOneRecord() {
	s.inBubble(func() {
		f := s.open(s.T().TempDir(), 2)
		m := f.join(3)
		f.takes(m, 1, 2)

		f.nack(time.Second, 1)
		f.ack(1)
		f.ack(2)
		f.nack(0, 1, 2)
		time.Sleep(time.Minute)
		f.takesNothing(m)
		s.Equal(uint64(2), f.position())
	})
}

// A late nack takes the record from the member that holds it now.
func (s *GroupsSuite) TestLateNack() {
	f := s.open(s.T().TempDir(), 1)
	a, b := f.join(1), f.join(1)
	f.takes(a, 1, 1)
	a.Leave()
	f.takes(b, 1, 1)
	f.nack(0, 1)
	f.takes(f.join(1), 1, 1)
}

func (s *GroupsSuite) TestLeave() {
	f := s.open(s.T().TempDir(), 5)
	a, b := f.join(3), f.join(5)
	f.takes(a, 1, 3)
	a.Leave()
	a.Leave()
	f.takes(b, 1, 5)
	s.Equal(1, f.info().Members)

	_, _, err := a.Next(context.Background(), noLimit, nil, nil)
	s.ErrorIs(err, ErrLeft)
}

func (s *GroupsSuite) TestGiveBack() {
	f := s.open(s.T().TempDir(), 5)
	a, b := f.join(4), f.join(1)
	f.takes(a, 1, 4)
	f.nack(0, 4)
	f.takes(b, 4, 4)

	// 4 is b's by now.
	a.GiveBack(2, 4)
	f.takesNothing(b)
	f.takes(a, 2, 3)
	s.Equal(uint64(4), f.info().Held)
}

// A member that held one record too long ends, and gives back all it holds.
func (s *GroupsSuite) TestAckTimeout() {
	s.inBubble(func() {
		f := s.open(s.T().TempDir(), 3)
		a, b := f.join(6), f.join(6)
		f.takes(a, 1, 3)
		time.Sleep(hold - 1)
		f.topic.set(1, 6)
		f.nack(0, 3)
		f.takes(a, 3, 6)
		f.takesNothing(b)

		time.Sleep(time.Nanosecond)
		f.takes(b, 1, 6)
		a.Leave()
		_, _, err := a.Next(context.Background(), noLimit, nil, nil)
		s.Require().ErrorIs(err, ErrAckTimeout)

		// The late ack still counts.
		f.ack(1)
		s.Equal(uint64(1), f.position())
		s.Equal(uint64(5), f.info().Held)
	})
}

// A member that acks in time stays, however long it runs.
func (s *GroupsSuite) TestAckInTime() {
	s.inBubble(func() {
		f := s.open(s.T().TempDir(), 5)
		m := f.join(1)
		for id := uint64(1); id <= 5; id++ {
			f.takes(m, id, id)
			time.Sleep(hold - 1)
			f.ack(id)
		}
		time.Sleep(time.Hour)
		f.takesNothing(m)
	})
}

// Whatever frees a record or makes room wakes a waiting member. Each case is
// run with the change made while the member waits, and with it made just before
// the member starts to wait.
func (s *GroupsSuite) TestWaitingMemberWakes() {
	tests := []struct {
		name string
		// setup returns the member that will wait, and change what wakes it.
		setup        func(f *fixture) (m *Member, change func())
		expectedFrom uint64
		expectedTo   uint64
	}{
		{name: "new record", expectedFrom: 3, expectedTo: 3, setup: func(f *fixture) (*Member, func()) {
			m := f.join(5)
			f.takes(m, 1, 2)
			return m, func() { f.topic.set(1, 3) }
		}},
		{name: "ack of its own", expectedFrom: 2, expectedTo: 2, setup: func(f *fixture) (*Member, func()) {
			m := f.join(1)
			f.takes(m, 1, 1)
			return m, func() { f.ack(1) }
		}},
		{name: "nack by another", expectedFrom: 2, expectedTo: 2, setup: func(f *fixture) (*Member, func()) {
			f.takes(f.join(2), 1, 2)
			return f.join(1), func() { f.nack(0, 2) }
		}},
		{name: "nack of its own with a delay", expectedFrom: 4, expectedTo: 4, setup: func(f *fixture) (*Member, func()) {
			f.takes(f.join(1), 1, 1)
			f.ack(1)
			f.topic.set(1, 3)
			// The other's hold keeps the earliest deadline where it is.
			f.takes(f.join(1), 2, 2)
			m := f.join(1)
			f.takes(m, 3, 3)
			f.topic.set(1, 4)
			return m, func() { f.nack(time.Hour, 3) }
		}},
		{name: "another leaves", expectedFrom: 1, expectedTo: 2, setup: func(f *fixture) (*Member, func()) {
			other := f.join(2)
			f.takes(other, 1, 2)
			return f.join(5), other.Leave
		}},
		{name: "another gives back", expectedFrom: 2, expectedTo: 2, setup: func(f *fixture) (*Member, func()) {
			other := f.join(2)
			f.takes(other, 1, 2)
			return f.join(5), func() { other.GiveBack(2, 2) }
		}},
		{name: "its records removed", expectedFrom: 9, expectedTo: 9, setup: func(f *fixture) (*Member, func()) {
			m := f.join(1)
			f.takes(m, 1, 1)
			return m, func() { f.topic.set(9, 9) }
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			s.inBubble(func() {
				f := s.open(s.T().TempDir(), 2)
				m, change := tc.setup(f)
				results := f.next(context.Background(), m, nil)
				synctest.Wait()
				s.Require().Empty(results)
				start := time.Now()
				change()
				s.Equal(nextResult{from: tc.expectedFrom, to: tc.expectedTo}, <-results)
				s.Zero(time.Since(start), "a timer, not a wake-up")
			})
		})
		s.Run(tc.name+", just before the wait", func() {
			s.inBubble(func() {
				f := s.open(s.T().TempDir(), 2)
				m, change := tc.setup(f)
				newRecords := f.topic.watch()
				from, _, deadline, err := m.take(noLimit)
				s.Require().NoError(err)
				s.Require().Zero(from)
				change()
				start := time.Now()
				s.Require().NoError(m.wait(context.Background(), newRecords, nil, deadline))
				s.Zero(time.Since(start), "a timer, not a wake-up")
			})
		})
	}
}

// A waiting member notices a deadline set after it began to wait. The member
// that took the record may be stuck sending it, so no one else would.
func (s *GroupsSuite) TestWaitingMemberSeesLaterDeadline() {
	tests := []struct {
		name string
		// change gives the other member records 1 and 2.
		change   func(f *fixture, other *Member)
		wait     time.Duration
		expected nextResult
	}{
		{name: "hold of a stuck member", wait: hold, expected: nextResult{from: 1, to: 2}, change: func(f *fixture, other *Member) {
			f.takes(other, 1, 2)
		}},
		{name: "delay shorter than the hold", wait: time.Second, expected: nextResult{from: 2, to: 2}, change: func(f *fixture, other *Member) {
			f.takes(other, 1, 2)
			synctest.Wait()
			f.nack(time.Second, 2)
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			s.inBubble(func() {
				f := s.open(s.T().TempDir(), 0)
				waiting, other := f.join(5), f.join(2)
				// Only m.wake can wake it: it is not told about new records.
				results := make(chan nextResult, 1)
				go func() {
					from, to, err := waiting.Next(context.Background(), noLimit, nil, nil)
					results <- nextResult{from: from, to: to, err: err}
				}()
				synctest.Wait()

				start := time.Now()
				f.topic.set(1, 2)
				tc.change(f, other)
				s.Equal(tc.expected, <-results)
				s.Equal(tc.wait, time.Since(start))
			})
		})
	}
}

// A member that waits while it holds a record ends by itself at its timeout.
func (s *GroupsSuite) TestWaitingMemberTimesOut() {
	s.inBubble(func() {
		f := s.open(s.T().TempDir(), 1)
		m := f.join(5)
		f.takes(m, 1, 1)
		start := time.Now()
		_, _, err := m.Next(context.Background(), noLimit, nil, nil)
		s.Require().ErrorIs(err, ErrAckTimeout)
		s.Equal(hold, time.Since(start))
		s.Equal(0, f.info().Members)
	})
}

// Next ends when told to, while it waits and when there are records.
func (s *GroupsSuite) TestNextEnds() {
	for _, records := range []uint64{0, 5} {
		s.inBubble(func() {
			f := s.open(s.T().TempDir(), records)
			stop := make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if records > 0 {
				close(stop)
				cancel()
			}
			stopped := f.next(context.Background(), f.join(1), stop)
			canceled := f.next(ctx, f.join(1), nil)
			synctest.Wait()
			if records == 0 {
				close(stop)
				cancel()
			}
			s.Equal(nextResult{err: ErrStopped}, <-stopped)
			s.Equal(nextResult{err: context.Canceled}, <-canceled)
		})
	}
}

// Records removed from the topic are skipped and counted, held or not. Those
// already acked are not counted.
func (s *GroupsSuite) TestRemovedRecords() {
	f := s.open(s.T().TempDir(), 10)
	m := f.join(4)
	f.takes(m, 1, 4)
	f.ack(1, 3)
	f.topic.set(6, 10)

	expected := Info{Name: workers, Position: 5, Lag: 5, Members: 1, Removed: 3}
	s.Equal(expected, f.info())
	s.Len(f.warns, 1)
	f.ack(2)
	f.takes(m, 6, 9)
	s.Len(f.warns, 1)

	// The file still has the old position, so a restart counts them again.
	m.Leave()
	re := f.reopen()
	expected.Members = 0
	s.Equal(expected, re.info())
	re.ack(6)
	expected.Position, expected.Lag = 6, 4
	s.Equal(expected, re.reopen().info())
}

// Records a member still holds when those before them are removed stay held, the
// first one left included, and are free once it leaves.
func (s *GroupsSuite) TestRemovedBeforeHeld() {
	f := s.open(s.T().TempDir(), 4)
	m := f.join(4)
	f.takes(m, 1, 4)
	f.topic.set(3, 4)
	s.Equal(uint64(2), f.info().Held)
	m.Leave()
	f.takes(f.join(4), 3, 4)
}

// Records acked right after the removed ones move the position on too, and
// nothing is reported when every removed record was acked.
func (s *GroupsSuite) TestRemovedUpToAcked() {
	f := s.open(s.T().TempDir(), 10)
	f.join(1).Leave()
	f.ack(2, 5, 6)
	f.topic.set(5, 10)
	s.Equal(Info{Name: workers, Position: 6, Lag: 4, Removed: 3}, f.info())

	f.ack(7, 8)
	f.topic.set(8, 10)
	s.Equal(uint64(3), f.info().Removed)
	s.Len(f.warns, 1)
}

// A move ends delays: an old one does not free a record that a member holds now.
func (s *GroupsSuite) TestMoveEndsDelays() {
	s.inBubble(func() {
		f := s.open(s.T().TempDir(), 1)
		m := f.join(1)
		f.takes(m, 1, 1)
		f.nack(hold/2, 1)
		m.Leave()
		s.Require().NoError(f.SetPosition(context.Background(), workers, 1))

		a, b := f.join(1), f.join(1)
		f.takes(a, 1, 1)
		time.Sleep(hold / 2)
		f.takesNothing(b)
		s.Equal(uint64(1), f.info().Held)
	})
}

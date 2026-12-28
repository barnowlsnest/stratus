package groups

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// blockWrites makes every file write wait: entered gets a value when one
// starts, and it goes on, or fails, with what is sent to proceed.
func (f *fixture) blockWrites() (entered chan struct{}, proceed chan error) {
	entered, proceed = make(chan struct{}), make(chan error)
	f.sync = func(file *os.File) error {
		if !isTemp(filepath.Base(file.Name())) {
			return file.Sync()
		}
		entered <- struct{}{}

		return <-proceed
	}

	return entered, proceed
}

// failSyncs makes the next syncs, one for each of fail, fail where that is
// true. Later ones work.
func (f *fixture) failSyncs(fail ...bool) {
	f.sync = func(file *os.File) error {
		if len(fail) == 0 {
			return file.Sync()
		}
		failed := fail[0]
		fail = fail[1:]
		if failed {
			return errDisk
		}

		return file.Sync()
	}
}

func failedSync(*os.File) error { return errDisk }

// receive returns the next value from ch, and fails the test if none comes.
func receive[T any](s *GroupsSuite, ch <-chan T) T {
	s.T().Helper()

	select {
	case v := <-ch:
		return v
	case <-time.After(testWait):
		s.FailNow("nothing received")
	}

	panic("unreachable")
}

// run runs op on a goroutine.
func run(op func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- op() }()

	return done
}

func (f *fixture) runAck(ids ...uint64) <-chan error {
	return run(func() error { return f.Ack(context.Background(), workers, ids) })
}

// Acks out of order survive a restart; what was held or delayed is free again.
func (s *GroupsSuite) TestRestart() {
	f := s.open(s.T().TempDir(), 8)
	m := f.join(6)
	f.takes(m, 1, 6)
	f.ack(1, 4, 6)
	f.nack(time.Hour, 2)

	re := f.reopen()
	s.Equal(Info{Name: workers, Position: 1, Lag: 5, AckedAhead: 2}, re.info())
	m = re.join(6)
	re.takes(m, 2, 3)
	re.takes(m, 5, 5)
	re.takes(m, 7, 8)
}

func (s *GroupsSuite) TestNamesOnDisk() {
	f := s.open(s.T().TempDir(), 5)
	names := []string{"\x00/..", "a b", strings.Repeat("n", MaxNameLen)}
	for i, name := range names {
		m, err := f.Join(context.Background(), name, uint64(i+1), 1, hold)
		s.Require().NoError(err)
		m.Leave()
	}

	infos := f.reopen().List()
	s.Require().Len(infos, len(names))
	for i, info := range infos {
		s.Equal(Info{Name: names[i], Position: uint64(i), Lag: uint64(5 - i)}, info)
	}
}

func (s *GroupsSuite) TestLoadRefused() {
	good := fileState{Version: fileVersion, Position: 2, Acked: []idRange{{4, 5}}}
	encode := func(state fileState) string {
		data, err := state.encode()
		s.Require().NoError(err)

		return string(data)
	}
	sealed := func(line string) string {
		return fmt.Sprintf("%s\n%08x\n", line, crc32.Checksum([]byte(line), castagnoli))
	}

	tests := []struct {
		name      string
		file      string
		data      string
		maxGroups int
		expected  error
	}{
		{name: "whole", file: "61", data: encode(good), maxGroups: 1},
		{name: "too many", file: "61", data: encode(good), expected: ErrTooManyFiles},
		{name: "empty", file: "61", maxGroups: 1, expected: ErrBadFile},
		{name: "cut short", file: "61", data: encode(good)[:20], maxGroups: 1, expected: ErrBadFile},
		{name: "a digit changed", file: "61", data: strings.Replace(encode(good), `"position":2`, `"position":1`, 1), maxGroups: 1, expected: ErrBadFile},
		{name: "not JSON", file: "61", data: sealed("position 2"), maxGroups: 1, expected: ErrBadFile},
		{name: "other version", file: "61", data: encode(fileState{Version: 2}), maxGroups: 1, expected: ErrBadFile},
		{name: "position past the last", file: "61", data: encode(fileState{Version: 1, Position: 6}), maxGroups: 1, expected: ErrBadFile},
		{name: "highest position, acked from 1", file: "61", maxGroups: 1, expected: ErrBadFile,
			data: encode(fileState{Version: 1, Position: math.MaxUint64, Acked: []idRange{{1, 2}}})},
		{name: "acked past the last", file: "61", data: encode(fileState{Version: 1, Acked: []idRange{{3, 6}}}), maxGroups: 1, expected: ErrBadFile},
		{name: "ranges out of order", file: "61", data: encode(fileState{Version: 1, Acked: []idRange{{4, 5}, {2, 2}}}),
			maxGroups: 1, expected: ErrBadFile},
		{name: "range backwards", file: "61", data: encode(fileState{Version: 1, Acked: []idRange{{4, 3}}}), maxGroups: 1, expected: ErrBadFile},
		{name: "not hex", file: "notes", data: encode(good), maxGroups: 1, expected: ErrBadFile},
		{name: "name not UTF-8", file: "ff", data: encode(good), maxGroups: 1, expected: ErrBadFile},
		{name: "upper-case hex", file: "6A", data: encode(good), maxGroups: 1, expected: ErrBadFile},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			path := filepath.Join(dir, groupsDir, tc.file)
			s.Require().NoError(os.Mkdir(filepath.Dir(path), dirMode))
			s.Require().NoError(os.WriteFile(path, []byte(tc.data), 0o600))

			set, err := New(WithDir(dir), WithMaxGroups(tc.maxGroups), WithMaxUnacked(1), WithRange((&topic{}).readRange))
			s.Require().NoError(err)
			err = set.Load(5)
			s.Require().ErrorIs(err, tc.expected)
			if errors.Is(tc.expected, ErrBadFile) {
				s.ErrorContains(err, path)
			}
		})
	}
}

func (s *GroupsSuite) TestLoadRemovesTempFiles() {
	f := s.open(s.T().TempDir(), 5)
	f.join(1)
	temp := filepath.Join(f.dir, groupsDir, "group.123.tmp")
	s.Require().NoError(os.WriteFile(temp, []byte("half"), 0o600))

	s.Len(f.reopen().List(), 1)
	s.NoFileExists(temp)
}

// Nothing but the group's file is left after a write, even one that failed.
func (s *GroupsSuite) TestNoTempFilesLeft() {
	f := s.open(s.T().TempDir(), 5)
	f.join(1)
	f.ack(1)
	dir := filepath.Join(f.dir, groupsDir)

	// A directory in its place makes the rename fail.
	path := f.path(workers)
	s.Require().NoError(os.Remove(path))
	s.Require().NoError(os.Mkdir(path, dirMode))
	s.Require().Error(f.Ack(context.Background(), workers, []uint64{2}))

	entries, err := os.ReadDir(dir)
	s.Require().NoError(err)
	s.Len(entries, 1)
}

// Two first joins create one group: the second one, which had found none, joins
// what the first created meanwhile, and its start ID is ignored.
func (s *GroupsSuite) TestJoinTogether() {
	f := s.open(s.T().TempDir(), 5)
	f.beforeCreate = func() {
		f.beforeCreate = nil
		_, err := f.Join(context.Background(), workers, 2, 1, hold)
		s.Require().NoError(err)
	}
	_, err := f.Join(context.Background(), workers, 4, 1, hold)
	s.Require().NoError(err)

	expected := Info{Name: workers, Position: 1, Lag: 4, Members: 2}
	s.Equal(expected, f.info())
}

// A join that fails leaves no group, whichever sync fails: of the topic's
// directory, of the temporary file, or of the groups directory once the file is
// in place.
func (s *GroupsSuite) TestCreateFails() {
	for _, fail := range [][]bool{{true}, {false, true}, {false, false, true}} {
		s.Run(fmt.Sprint("sync ", len(fail)), func() {
			f := s.open(s.T().TempDir(), 5)
			f.failSyncs(fail...)
			_, err := f.Join(context.Background(), workers, 0, 1, hold)
			s.Require().ErrorIs(err, errDisk)
			s.Empty(f.List())
			s.Empty(f.reopen().List())
			f.join(1)
		})
	}
}

// Everything a power loss could take is synced: a new file before it replaces
// the old one, and each directory after an entry in it changed.
func (s *GroupsSuite) TestSyncs() {
	f := s.open(s.T().TempDir(), 5)
	path := f.path(workers)
	const temp = "temp"
	var actual []string
	var before []byte
	f.sync = func(file *os.File) error {
		name := file.Name()
		if isTemp(filepath.Base(name)) {
			name = temp
			now, _ := os.ReadFile(path)
			s.Equal(before, now, "replaced before the sync")
		}
		actual = append(actual, name)

		return file.Sync()
	}
	step := func(expected ...string) {
		s.T().Helper()
		s.Equal(expected, actual)
		actual = nil
		before, _ = os.ReadFile(path)
	}

	m := f.join(1)
	step(f.dir, temp, filepath.Dir(path))
	f.ack(1)
	step(temp, filepath.Dir(path))
	m.Leave()
	s.Require().NoError(f.SetPosition(context.Background(), workers, 1))
	step(temp, filepath.Dir(path))
	s.Require().NoError(f.Delete(context.Background(), workers))
	step(filepath.Dir(path))
}

// An ack returns only once the file has it, and acks that wait for a write in
// progress share the next one.
func (s *GroupsSuite) TestAcksShareWrite() {
	f := s.open(s.T().TempDir(), 5)
	f.join(5)
	g := f.groups[workers]
	entered, proceed := f.blockWrites()

	first := f.runAck(1)
	receive(s, entered)
	var waiting []<-chan error
	for _, id := range []uint64{2, 3} {
		version, err := g.applyAck(context.Background(), []uint64{id})
		s.Require().NoError(err)
		waiting = append(waiting, run(func() error { return g.save(version) }))
	}
	s.Empty(first)

	proceed <- nil
	s.Require().NoError(receive(s, first))
	receive(s, entered)
	// Not reopen: that removes the temporary file being written.
	data, err := os.ReadFile(f.path(workers))
	s.Require().NoError(err)
	stored, err := decodeFile(data, 5)
	s.Require().NoError(err)
	s.Equal(uint64(1), stored.Position)
	for _, ack := range waiting {
		s.Empty(ack)
	}

	// A third write would wait for entered to be read, and time out below.
	proceed <- nil
	for _, ack := range waiting {
		s.Require().NoError(receive(s, ack))
	}
	s.Equal(uint64(3), f.reopen().position())
}

// A repeated ack must not report success while the first one's write runs.
func (s *GroupsSuite) TestRepeatedAckWaitsForWrite() {
	f := s.open(s.T().TempDir(), 5)
	f.join(5)
	entered, proceed := f.blockWrites()
	first := f.runAck(1)
	receive(s, entered)

	g := f.groups[workers]
	version, err := g.applyAck(context.Background(), []uint64{1})
	s.Require().NoError(err)
	repeated := run(func() error { return g.save(version) })
	proceed <- errDisk
	s.Require().ErrorIs(receive(s, first), errDisk)

	// The first write failed, so the repeated ack makes its own.
	receive(s, entered)
	proceed <- nil
	s.Require().NoError(receive(s, repeated))
}

// After a failed write the ack is an error, and a retry writes again although
// there is nothing new to ack.
func (s *GroupsSuite) TestAckRetryAfterFailedWrite() {
	f := s.open(s.T().TempDir(), 5)
	f.join(5)
	f.sync = failedSync
	s.Require().ErrorIs(f.Ack(context.Background(), workers, []uint64{1}), errDisk)
	s.Require().ErrorIs(f.Ack(context.Background(), workers, []uint64{1}), errDisk)
	s.Equal(uint64(0), f.reopen().position())

	f.sync = (*os.File).Sync
	f.ack(1)
	s.Equal(uint64(1), f.reopen().position())

	f.sync = failedSync
	f.ack(1)
}

// An ack whose write runs when the group is deleted is stored first. One that
// has not written yet gets ErrNotFound and does not bring the file back.
func (s *GroupsSuite) TestAckAndDelete() {
	f := s.open(s.T().TempDir(), 5)
	f.join(5).Leave()
	g := f.groups[workers]
	entered, proceed := f.blockWrites()

	stored := f.runAck(1)
	receive(s, entered)
	deleted := run(func() error { return f.Delete(context.Background(), workers) })
	s.Empty(deleted)
	proceed <- nil
	s.Require().NoError(receive(s, stored))
	s.Require().NoError(receive(s, deleted))

	// This one was applied before the delete and only had to be written.
	s.Require().ErrorIs(g.save(g.version+1), ErrNotFound)
	s.NoFileExists(f.path(workers))

	// These found the group before the delete.
	s.Require().ErrorIs(g.ack(context.Background(), []uint64{2}), ErrNotFound)
	s.Require().ErrorIs(g.ack(context.Background(), []uint64{6}), ErrNotFound, "ID past the last")
	f.topic.set(3, 5)
	s.Require().ErrorIs(g.ack(context.Background(), []uint64{4}), ErrNotFound)
	s.Empty(f.warns, "reported removed records for a deleted group")
	s.Require().ErrorIs(g.nack(context.Background(), []uint64{2}, 0), ErrNotFound)
	s.NoFileExists(f.path(workers))
	s.Require().ErrorIs(f.Ack(context.Background(), workers, []uint64{2}), ErrNotFound)
	s.Empty(f.reopen().List())
}

func (s *GroupsSuite) TestDelete() {
	f := s.open(s.T().TempDir(), 5)
	s.Require().ErrorIs(f.Delete(context.Background(), workers), ErrNotFound)
	s.Require().ErrorIs(f.Delete(context.Background(), ""), ErrBadName)

	m := f.join(1)
	f.ack(1, 2)
	s.Require().ErrorIs(f.Delete(context.Background(), workers), ErrHasMembers)
	s.FileExists(f.path(workers))
	m.Leave()
	s.Require().NoError(f.Delete(context.Background(), workers))
	s.NoFileExists(f.path(workers))

	// The name starts afresh.
	f.takes(f.join(1), 1, 1)
}

// A delete or move that fails is undone on disk too, even when only the sync
// after it failed. If it cannot be undone, the error says what may happen.
func (s *GroupsSuite) TestFailedChangeUndone() {
	changes := []struct {
		name  string
		apply func(f *fixture) error
		// syncs is how many syncs the change makes; the last is the directory's.
		syncs int
	}{
		{name: "delete", syncs: 1, apply: func(f *fixture) error { return f.Delete(context.Background(), workers) }},
		{name: "move", syncs: 2, apply: func(f *fixture) error { return f.SetPosition(context.Background(), workers, 5) }},
	}

	for _, tc := range changes {
		for _, undone := range []bool{true, false} {
			s.Run(fmt.Sprintf("%s, undone %t", tc.name, undone), func() {
				f := s.open(s.T().TempDir(), 5)
				f.join(1).Leave()
				f.ack(1, 3)
				before := f.info()

				fail := make([]bool, tc.syncs, tc.syncs+1)
				fail[tc.syncs-1] = true
				f.failSyncs(append(fail, !undone)...)
				err := tc.apply(f)
				s.Require().ErrorIs(err, errDisk)
				s.Equal(before, f.info())
				if undone {
					s.NotContains(err.Error(), "restart")
					s.Equal(before, f.reopen().info())
				} else {
					s.Contains(err.Error(), "a restart may still apply the change")
				}

				// Either way an ack puts the file right, with nothing new in it.
				f.ack(1)
				s.Equal(before, f.reopen().info())
				s.Require().NoError(tc.apply(f))
			})
		}
	}
}

func (s *GroupsSuite) TestSetPosition() {
	tests := []struct {
		name     string
		group    string
		nextID   uint64
		expected error
	}{
		{name: "back", group: workers, nextID: 3},
		{name: "forward", group: workers, nextID: 9},
		{name: "past the last record", group: workers, nextID: 11},
		{name: "zero", group: workers, expected: ErrOutOfRange},
		{name: "before the first", group: workers, nextID: 2, expected: ErrOutOfRange},
		{name: "too far", group: workers, nextID: 12, expected: ErrOutOfRange},
		{name: "unknown group", group: "other", nextID: 3, expected: ErrNotFound},
		{name: "bad name", nextID: 3, expected: ErrBadName},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			f := s.open(s.T().TempDir(), 10)
			m := f.join(6)
			f.takes(m, 1, 6)
			f.topic.set(3, 10)
			f.ack(3, 5, 6)
			f.nack(time.Hour, 4)
			s.Require().ErrorIs(f.SetPosition(context.Background(), workers, 3), ErrHasMembers)
			m.Leave()

			before := f.info()
			s.Require().ErrorIs(f.SetPosition(context.Background(), tc.group, tc.nextID), tc.expected)
			if tc.expected != nil {
				s.Equal(before, f.info())
				return
			}

			expected := Info{Name: workers, Position: tc.nextID - 1, Lag: 11 - tc.nextID, Removed: 2}
			s.Equal(expected, f.info())
			s.Equal(expected, f.reopen().info())
			f.topic.set(3, 11)
			f.takes(f.join(100), tc.nextID, 11)
		})
	}
}

// A member that timed out no longer keeps the group from being moved or
// deleted, although its stream may still be open.
func (s *GroupsSuite) TestChangeAfterAckTimeout() {
	s.inBubble(func() {
		f := s.open(s.T().TempDir(), 5)
		f.takes(f.join(1), 1, 1)
		time.Sleep(hold)
		s.Require().NoError(f.SetPosition(context.Background(), workers, 2))
		m := f.join(1)
		f.takes(m, 2, 2)
		time.Sleep(hold)
		s.Require().NoError(f.Delete(context.Background(), workers))
		m.GiveBack(2, 2)
		m.Leave()
	})
}

// An ack applied before a move is dropped by it, and does not write the old
// position back.
func (s *GroupsSuite) TestAckAndSetPosition() {
	f := s.open(s.T().TempDir(), 5)
	f.join(1).Leave()
	g := f.groups[workers]
	version, err := g.applyAck(context.Background(), []uint64{1, 2, 4})
	s.Require().NoError(err)
	s.Require().NoError(f.SetPosition(context.Background(), workers, 1))
	s.Require().NoError(g.save(version))

	expected := Info{Name: workers, Lag: 5}
	s.Equal(expected, f.info())
	s.Equal(expected, f.reopen().info())

	// The first ack after a move is stored.
	f.ack(1)
	s.Equal(uint64(1), f.reopen().position())
}

// While a group is moved no one can join it, and an ack waits and then counts
// after the move.
func (s *GroupsSuite) TestDuringSetPosition() {
	f := s.open(s.T().TempDir(), 5)
	f.join(1).Leave()
	g := f.groups[workers]
	entered, proceed := f.blockWrites()
	moved := run(func() error { return f.SetPosition(context.Background(), workers, 4) })
	receive(s, entered)

	s.False(f.mu.TryRLock(), "a join could get in during the move")
	s.False(g.fileMu.TryLock(), "an ack could write during the move")
	s.False(g.mu.TryLock(), "an ack could be applied during the move")
	acked := run(func() error { return g.ack(context.Background(), []uint64{4}) })
	proceed <- nil
	s.Require().NoError(receive(s, moved))
	receive(s, entered)
	proceed <- nil
	s.Require().NoError(receive(s, acked))
	s.Equal(uint64(4), f.position())
	s.Equal(uint64(4), f.reopen().position())
}

// A nack during a delete waits for it, and then finds no group.
func (s *GroupsSuite) TestDuringDelete() {
	f := s.open(s.T().TempDir(), 5)
	f.join(1).Leave()
	g := f.groups[workers]
	syncs := 0
	f.sync = func(file *os.File) error {
		syncs++
		s.False(g.mu.TryLock(), "a nack could see the group during the delete")

		return file.Sync()
	}
	s.Require().NoError(f.Delete(context.Background(), workers))
	s.Equal(1, syncs)
}

// Unless a test replaces it, files are really synced: a closed one cannot be.
func (s *GroupsSuite) TestSyncIsReal() {
	f := s.open(s.T().TempDir(), 5)
	file, err := os.Create(filepath.Join(f.dir, "closed"))
	s.Require().NoError(err)
	s.Require().NoError(file.Close())
	s.Require().ErrorIs(f.sync(file), os.ErrClosed)
}

// A group cannot be moved or deleted between a join's lookup and the member
// being in it, whether the group was there or is created.
func (s *GroupsSuite) TestJoinHoldsSet() {
	f := s.open(s.T().TempDir(), 5)
	joins := 0
	f.beforeJoin = func() {
		joins++
		s.False(f.mu.TryLock(), "the group could be deleted now")
	}
	f.join(1)
	f.join(1)
	s.Equal(2, joins)
}

// The same group name in two topics is two groups.
func (s *GroupsSuite) TestTwoTopics() {
	one, other := s.open(s.T().TempDir(), 5), s.open(s.T().TempDir(), 5)
	one.join(1)
	other.join(1)
	one.ack(1, 2)
	s.Equal(uint64(2), one.position())
	s.Equal(uint64(0), other.position())
}

// goneCtx is the context of a caller that gave up. locked runs whenever it is
// asked.
type goneCtx struct {
	context.Context
	locked func()
}

func (c goneCtx) Err() error {
	c.locked()

	return context.Canceled
}

// changesByCaller is every call that changes a group. Before the call the group has a
// member that holds record 1 (members), has none, or does not exist (absent).
var changesByCaller = []struct {
	name    string
	members bool
	absent  bool
	apply   func(ctx context.Context, f *fixture) error
}{
	{name: "ack", members: true, apply: func(ctx context.Context, f *fixture) error { return f.Ack(ctx, workers, []uint64{1}) }},
	{name: "nack", members: true, apply: func(ctx context.Context, f *fixture) error { return f.Nack(ctx, workers, []uint64{1}, 0) }},
	{name: "move", apply: func(ctx context.Context, f *fixture) error { return f.SetPosition(ctx, workers, 4) }},
	{name: "delete", apply: func(ctx context.Context, f *fixture) error { return f.Delete(ctx, workers) }},
	{name: "join", apply: joinAs},
	{name: "create", absent: true, apply: joinAs},
}

func joinAs(ctx context.Context, f *fixture) error {
	_, err := f.Join(ctx, workers, 0, 1, hold)

	return err
}

// A call whose caller gave up while it waited changes nothing: it asks only
// once it holds the locks, when nothing can make it wait any more.
func (s *GroupsSuite) TestCallerGone() {
	for _, tc := range changesByCaller {
		s.Run(tc.name, func() {
			f := s.open(s.T().TempDir(), 5)
			if !tc.absent {
				m := f.join(1)
				f.takes(m, 1, 1)
				if !tc.members {
					m.Leave()
				}
			}
			before := f.List()

			asked := false
			ctx := goneCtx{Context: context.Background(), locked: func() {
				asked = true
				if g := f.groups[workers]; g != nil && tc.name != "join" {
					s.False(g.mu.TryLock(), "asked before the group was locked")
				} else {
					s.False(f.mu.TryLock(), "asked before the groups were locked")
				}
			}}
			s.Require().ErrorIs(tc.apply(ctx, f), context.Canceled)
			s.True(asked)
			s.Equal(before, f.List())
			s.Len(f.reopen().List(), len(before))
		})
	}
}

// The caller may also give up between the lookup that finds no group and its
// creation.
func (s *GroupsSuite) TestCallerGoneBeforeCreate() {
	f := s.open(s.T().TempDir(), 5)
	ctx, cancel := context.WithCancel(context.Background())
	f.beforeCreate = cancel
	s.Require().ErrorIs(joinAs(ctx, f), context.Canceled)
	s.Empty(f.List())
	s.Empty(f.reopen().List())
}

// A change that has begun is finished although the caller gives up meanwhile.
func (s *GroupsSuite) TestCallerGoneDuringChange() {
	for _, tc := range changesByCaller {
		if tc.name == "nack" || tc.name == "join" {
			continue // They write nothing.
		}
		s.Run(tc.name, func() {
			f := s.open(s.T().TempDir(), 5)
			if !tc.absent {
				f.join(1).Leave()
			}
			before := f.List()
			ctx, cancel := context.WithCancel(context.Background())
			f.sync = func(file *os.File) error {
				cancel()

				return file.Sync()
			}
			s.Require().NoError(tc.apply(ctx, f))
			s.Require().Error(ctx.Err())

			after := f.List()
			s.NotEqual(before, after)
			for i := range after {
				after[i].Members = 0
			}
			s.Equal(after, f.reopen().List())
		})
	}
}

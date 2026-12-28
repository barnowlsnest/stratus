// Package groups keeps the consumer groups of one topic. The members of a group
// share the topic's records: each goes to one member and is acked by its ID.
// What a member does not ack goes to another when it leaves or takes too long,
// so a record is delivered at least once. What is acked is kept in one file per
// group, groups/<hex of name> in the topic's directory.
//
// Locks are taken in this order: Groups.mu, group.fileMu, group.mu. No goroutine
// runs in the background: members notice passed deadlines while they look or
// wait for records, and so does every operation whose result depends on them.
//
// Every call that changes a group takes a context and checks it once it holds the
// locks, right before the change: one whose caller gave up meanwhile changes
// nothing. A change that has begun is finished, so the group and its file agree.
package groups

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
)

const (
	// MaxNameLen is the longest group name in bytes: its hex fits the 255 bytes
	// a file name may have.
	MaxNameLen = 127
	// MaxDelay is the longest delay a Nack may ask for.
	MaxDelay = 24 * time.Hour

	groupsDir = "groups"
)

type (
	// Groups is the set of groups of one topic.
	Groups struct {
		readRange func() (first, last uint64)
		warn      func(msg string, fields ...logger.Field)
		// sync is (*os.File).Sync for every file and directory. Only tests
		// replace it.
		sync func(f *os.File) error
		// beforeCreate, when set, runs in Join once it has found no group, before
		// it takes mu. Only tests set it.
		beforeCreate func()
		// beforeJoin, when set, runs right before a member is added to a group.
		// Only tests set it.
		beforeJoin func()
		// groups is guarded by mu.
		groups     map[string]*group
		dir        string
		maxGroups  int
		maxUnacked uint64
		// mu is held to create, move or delete a group, file write included, so no
		// one joins one meanwhile. Every other call on the topic's groups waits for
		// that write too, except those of members, which wait only when it is
		// their own group's: a member that timed out may still make some.
		mu sync.RWMutex
	}

	// Info describes a group.
	Info struct {
		Name string
		// Position is the last ID the group is done with: every record up to it is
		// acked, removed, or before where the group was started or moved to.
		Position uint64
		// Lag is how many records after Position are not acked, held ones included.
		Lag uint64
		// Held is how many records the members hold.
		Held uint64
		// Delayed is how many records wait out the delay of a nack.
		Delayed uint64
		// AckedAhead is how many records beyond Position are acked. Held, Delayed
		// and AckedAhead together are what the max unacked limits.
		AckedAhead uint64
		Members    int
		// Removed is how many records were removed from the topic before the group
		// acked them.
		Removed uint64
	}

	Option func(*Groups)
)

// WithDir sets the topic's directory.
func WithDir(dir string) Option {
	return func(s *Groups) {
		s.dir = dir
	}
}

// WithMaxGroups sets the most groups there may be; 0 allows none.
func WithMaxGroups(count int) Option {
	return func(s *Groups) {
		s.maxGroups = count
	}
}

// WithMaxUnacked sets the most records a group may have held, waiting out a
// nack's delay or acked beyond its position, all together. At the limit only the
// record right after the position is still delivered.
func WithMaxUnacked(count int) Option {
	return func(s *Groups) {
		s.maxUnacked = uint64(max(count, 0))
	}
}

// WithRange sets what returns the first and last ID that can be read, both 0
// while there is none. Neither may ever go back. last may be below first for a
// while, as when records are deleted before they became readable. It is called
// with a group locked, so it must be quick and must not call Groups.
func WithRange(readRange func() (first, last uint64)) Option {
	return func(s *Groups) {
		s.readRange = readRange
	}
}

func New(opts ...Option) (*Groups, error) {
	s := &Groups{groups: make(map[string]*group), warn: sharedlog.Warn, sync: (*os.File).Sync}
	for _, opt := range opts {
		opt(s)
	}

	if s.dir == "" || s.readRange == nil {
		return nil, ErrNilOption
	}
	if s.maxGroups < 0 || s.maxUnacked < 1 {
		return nil, ErrBadLimit
	}

	return s, nil
}

// Load reads the groups on disk; last is the last ID in the topic's WAL. Call
// it once, before anything else. It removes temporary files a crash left, and
// fails on any other file that is not a whole group's.
func (s *Groups) Load(last uint64) error {
	dir := filepath.Join(s.dir, groupsDir)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		if isTemp(entry.Name()) {
			if err := os.Remove(path); err != nil {
				return err
			}
			continue
		}

		name, ok := groupOfFile(entry.Name())
		if !ok {
			return fmt.Errorf("%w: %s: the name is not a group's", ErrBadFile, path)
		}
		data, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return err
		}
		state, err := decodeFile(data, last)
		if err != nil {
			return fmt.Errorf("%w: %s: %w", ErrBadFile, path, err)
		}
		s.groups[name] = newGroup(s, name, &state)
	}

	if len(s.groups) > s.maxGroups {
		return fmt.Errorf("%w: %d groups in %s, max_groups is %d", ErrTooManyFiles, len(s.groups), dir, s.maxGroups)
	}

	return nil
}

// Join adds a member to a group, creating the group if there is none. A new
// group starts at startID, 0 being the first record; for an existing one startID
// is ignored. The member holds at most maxUnacked records, each for at most
// ackTimeout. Call Leave when done.
func (s *Groups) Join(ctx context.Context, name string, startID, maxUnacked uint64, ackTimeout time.Duration) (*Member, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	if maxUnacked == 0 || ackTimeout <= 0 {
		return nil, ErrBadMember
	}

	m := &Member{maxUnacked: maxUnacked, ackTimeout: ackTimeout, wake: make(chan struct{}, 1), held: make(map[uint64]*pendingRecord)}
	joined, err := s.joinExisting(ctx, name, m)
	if err != nil {
		return nil, err
	}
	if joined {
		return m, nil
	}

	if s.beforeCreate != nil {
		s.beforeCreate()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Another join may have created it since.
	g, ok := s.groups[name]
	if !ok {
		if g, err = s.create(name, startID); err != nil {
			return nil, err
		}
	}
	g.join(m)

	return m, nil
}

// joinExisting adds m to a group that exists. It holds mu throughout, so the
// group cannot be moved or deleted in between.
func (s *Groups) joinExisting(ctx context.Context, name string, m *Member) (joined bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := ctx.Err(); err != nil {
		return false, err
	}

	g, ok := s.groups[name]
	if ok {
		g.join(m)
	}

	return ok, nil
}

func (g *group) join(m *Member) {
	if g.set.beforeJoin != nil {
		g.set.beforeJoin()
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	m.group = g
	g.members[m] = struct{}{}
}

// create writes a new group's file and adds the group; the caller holds mu.
func (s *Groups) create(name string, startID uint64) (*group, error) {
	if len(s.groups) >= s.maxGroups {
		return nil, ErrLimit
	}

	first, last := s.topicRange()
	if startID == 0 {
		startID = first
	}
	if startID < first || startID > last+1 {
		return nil, ErrOutOfRange
	}

	state := fileState{Version: fileVersion, Position: startID - 1}
	if err := s.createFile(s.path(name), &state); err != nil {
		return nil, fmt.Errorf("create group %q: %w", name, err)
	}

	g := newGroup(s, name, &state)
	s.groups[name] = g

	return g, nil
}

// createFile writes a new group's file. On an error it leaves none behind, or a
// restart would find a group that was never created.
func (s *Groups) createFile(path string, state *fileState) error {
	if err := os.Mkdir(filepath.Dir(path), dirMode); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	// Even if the directory was there: the sync after its creation may have failed.
	if err := s.syncDir(s.dir); err != nil {
		return err
	}

	if err := s.writeState(path, state); err != nil {
		return errors.Join(err, s.removeFile(path))
	}

	return nil
}

func (s *Groups) writeState(path string, state *fileState) error {
	data, err := state.encode()
	if err != nil {
		return err
	}

	return s.writeFile(path, data)
}

// Ack marks records as processed and returns once that is stored. It takes all
// of ids or none. Acking a record again, or one another member now holds, is
// fine.
func (s *Groups) Ack(ctx context.Context, name string, ids []uint64) error {
	g, ids, err := s.lookup(name, ids)
	if err != nil {
		return err
	}

	return g.ack(ctx, ids)
}

// Nack gives records back to the group, to be delivered again after delay.
// Nothing is stored, so a restart ends the delay. Records no member holds are
// left alone.
func (s *Groups) Nack(ctx context.Context, name string, ids []uint64, delay time.Duration) error {
	if delay < 0 || delay > MaxDelay {
		return ErrBadDelay
	}

	g, ids, err := s.lookup(name, ids)
	if err != nil {
		return err
	}

	return g.nack(ctx, ids, delay)
}

// lookup returns a group, and a copy of ids that is sorted and has no repeats.
func (s *Groups) lookup(name string, ids []uint64) (g *group, sorted []uint64, err error) {
	if err := checkName(name); err != nil {
		return nil, nil, err
	}
	if len(ids) == 0 {
		return nil, nil, ErrNoIDs
	}
	sorted = slices.Compact(slices.Sorted(slices.Values(ids)))

	s.mu.RLock()
	defer s.mu.RUnlock()

	g, ok := s.groups[name]
	if !ok {
		return nil, nil, ErrNotFound
	}

	return g, sorted, nil
}

// List describes every group, sorted by name.
func (s *Groups) List() []Info {
	s.mu.RLock()
	defer s.mu.RUnlock()

	infos := make([]Info, 0, len(s.groups))
	for _, g := range s.groups {
		infos = append(infos, g.info())
	}
	slices.SortFunc(infos, func(a, b Info) int { return strings.Compare(a.Name, b.Name) })

	return infos
}

// SetPosition makes nextID the next record a group without members gets. What
// was acked beyond it is delivered again, and delays end.
func (s *Groups) SetPosition(ctx context.Context, name string, nextID uint64) error {
	return s.change(name, func(g *group) error { return g.setPosition(ctx, nextID) })
}

// Delete removes a group without members and its file.
func (s *Groups) Delete(ctx context.Context, name string) error {
	return s.change(name, func(g *group) error {
		if err := g.remove(ctx); err != nil {
			return err
		}
		delete(s.groups, name)

		return nil
	})
}

// change runs f on a group while no one can join it.
func (s *Groups) change(name string, f func(*group) error) error {
	if err := checkName(name); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	g, ok := s.groups[name]
	if !ok {
		return ErrNotFound
	}

	return f(g)
}

// topicRange is the topic's first and last ID. While it has no records to read,
// first is the ID the next one gets, and last the one before.
func (s *Groups) topicRange() (first, last uint64) {
	first, last = s.readRange()

	first = max(first, 1)

	return first, max(last, first-1)
}

func (s *Groups) path(name string) string {
	return filepath.Join(s.dir, groupsDir, fileName(name))
}

func checkName(name string) error {
	if name == "" || len(name) > MaxNameLen || !utf8.ValidString(name) {
		return ErrBadName
	}

	return nil
}

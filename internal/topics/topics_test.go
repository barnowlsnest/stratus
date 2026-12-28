package topics

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

const (
	testWait = 5 * time.Second
	orders   = "orders"
)

var errOpen = errors.New("open failed")

type TopicsSuite struct {
	suite.Suite
}

func TestTopicsSuite(t *testing.T) {
	suite.Run(t, new(TopicsSuite))
}

// fixture is a Topics over real WALs. onOpen, when set, runs before each WAL
// is opened and may fail it; start, when set, replaces how a stream is run;
// now, when set, gives the write clock of the storage in dir, nil for the default.
type fixture struct {
	*Topics
	onOpen func(dir string) error
	start  func(name string, str *stream.Stream)
	now    func(dir string) func() time.Time
	logMu  sync.Mutex
	opened []string
	failed []error
}

func (f *fixture) open(ctx context.Context, dir string) (*Topic, error) {
	f.logMu.Lock()
	f.opened = append(f.opened, dir)
	f.logMu.Unlock()

	if f.onOpen != nil {
		if err := f.onOpen(dir); err != nil {
			return nil, err
		}
	}

	w, _, err := wal.Open(dir)
	if err != nil {
		return nil, err
	}

	opts := []storage.Option{storage.WithWAL(w), storage.WithDir(dir), storage.WithDeduplicator(dedup.New(time.Hour))}
	if f.now != nil {
		opts = append(opts, storage.WithClock(f.now(dir)))
	}

	st, err := storage.New(ctx, opts...)
	if err != nil {
		return nil, errors.Join(err, w.Close())
	}

	str, err := stream.New(stream.WithStorage(st), stream.WithCache(ring.New[storage.Record](16)), stream.WithSubscriberBuffer(4))
	if err != nil {
		return nil, errors.Join(err, w.Close())
	}

	return &Topic{Stream: str, Close: w.Close}, nil
}

func (f *fixture) opens() []string {
	f.logMu.Lock()
	defer f.logMu.Unlock()

	return append([]string(nil), f.opened...)
}

func (f *fixture) failures() []error {
	f.logMu.Lock()
	defer f.logMu.Unlock()

	return append([]error(nil), f.failed...)
}

// newFixture returns the topics of dir, not opened yet, and what stops them.
func (s *TopicsSuite) newFixture(dir string, opts ...Option) (f *fixture, stop func()) {
	s.T().Helper()

	f = &fixture{}
	var wg sync.WaitGroup
	all, err := New(append([]Option{
		WithDir(dir),
		WithMaxTopics(4),
		WithMaxRecordSize(1 << 20),
		WithStartTimeout(testWait),
		WithOpen(f.open),
		WithRun(func(name string, str *stream.Stream) {
			if f.start != nil {
				f.start(name, str)
				return
			}
			wg.Go(func() { _ = str.Start(context.Background()) })
		}),
		WithFail(func(err error) {
			f.logMu.Lock()
			defer f.logMu.Unlock()
			f.failed = append(f.failed, err)
		}),
	}, opts...)...)
	s.Require().NoError(err)
	f.Topics = all

	var once sync.Once
	stop = func() {
		once.Do(func() {
			f.Stop(context.Background())
			wg.Wait()
			s.NoError(f.Close())
		})
	}
	s.T().Cleanup(stop)

	return f, stop
}

// startFixture is newFixture with every topic on disk open and started.
func (s *TopicsSuite) startFixture(dir string, opts ...Option) (f *fixture, stop func()) {
	s.T().Helper()

	f, stop = s.newFixture(dir, opts...)
	s.Require().NoError(f.OpenAll(context.Background()))
	f.RunAll()
	s.Require().NoError(f.WaitForStart(context.Background(), testWait))

	return f, stop
}

func oneRecord() []*storage.Record {
	return []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}}
}

func topicPath(dir, name string) string {
	return filepath.Join(dir, "topics", hex.EncodeToString([]byte(name)))
}

func (s *TopicsSuite) TestNewNeedsFunctions() {
	_, err := New(WithDir(s.T().TempDir()))
	s.ErrorIs(err, ErrNilOption)
}

// Looking a topic up never creates one.
func (s *TopicsSuite) TestGet() {
	dir := s.T().TempDir()
	f, _ := s.startFixture(dir)

	tests := []struct {
		name     string
		topic    string
		expected error
	}{
		{name: "default topic", topic: Default},
		{name: "unknown topic", topic: orders, expected: ErrNotFound},
		{name: "longest name", topic: strings.Repeat("x", MaxNameLen), expected: ErrNotFound},
		{name: "name too long", topic: strings.Repeat("x", MaxNameLen+1), expected: ErrNameTooLong},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			_, actual := f.Get(tc.topic)
			s.ErrorIs(actual, tc.expected)
			s.NoDirExists(filepath.Join(dir, "topics"))
		})
	}
}

// Two Adds that both find no topic create it once and get the same stream.
func (s *TopicsSuite) TestConcurrentCreate() {
	f, _ := s.startFixture(s.T().TempDir())

	var bothMissed sync.WaitGroup
	bothMissed.Add(2)
	f.beforeCreate = func() {
		bothMissed.Done()
		bothMissed.Wait()
	}

	var (
		wg     sync.WaitGroup
		actual [2]*stream.Stream
		errs   [2]error
	)
	for i := range actual {
		wg.Go(func() { actual[i], errs[i] = f.GetOrCreate(context.Background(), orders, oneRecord()) })
	}
	wg.Wait()

	s.NoError(errors.Join(errs[:]...))
	s.NotNil(actual[0])
	s.Same(actual[0], actual[1])
	s.Len(f.opens(), 2, "the default topic and one creation")
}

// While a topic is being created a lookup of another waits, then works; a
// shutdown does not wait, and the creation it meets finishes and is stopped
// with the rest.
func (s *TopicsSuite) TestDuringCreation() {
	dir := s.T().TempDir()
	f, _ := s.startFixture(dir)

	opening, release := make(chan struct{}), make(chan struct{})
	f.onOpen = func(string) error {
		close(opening)
		<-release

		return nil
	}

	var (
		wg      sync.WaitGroup
		created *stream.Stream
		errs    [3]error
	)
	wg.Go(func() { created, errs[0] = f.GetOrCreate(context.Background(), orders, oneRecord()) })
	<-opening

	s.False(f.mu.TryRLock(), "a lookup must wait for the creation")
	wg.Go(func() { _, errs[1] = f.Get(Default) })
	wg.Go(func() { _, errs[2] = f.Groups(orders) })
	f.StopCreating()
	close(release)
	wg.Wait()

	s.Require().NoError(errors.Join(errs[:]...))
	actual, err := f.Get(orders)
	s.NoError(err)
	s.Same(created, actual)

	_, err = f.GetOrCreate(context.Background(), "late", oneRecord())
	s.ErrorIs(err, ErrStopping)
	s.NoDirExists(topicPath(dir, "late"))

	f.Stop(context.Background())
	s.False(created.IsStarted())
}

// After StopCreating an existing topic still takes records.
func (s *TopicsSuite) TestStopCreatingKeepsTopics() {
	f, _ := s.startFixture(s.T().TempDir())
	f.StopCreating()

	_, err := f.GetOrCreate(context.Background(), Default, oneRecord())
	s.NoError(err)
}

func (s *TopicsSuite) TestLimit() {
	tests := []struct {
		name      string
		maxTopics int
	}{
		{name: "named topics off", maxTopics: 0},
		{name: "two topics", maxTopics: 2},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			f, _ := s.startFixture(dir, WithMaxTopics(tc.maxTopics))

			for i := range tc.maxTopics {
				_, err := f.GetOrCreate(context.Background(), string(rune('a'+i)), oneRecord())
				s.Require().NoError(err)
			}

			_, actual := f.GetOrCreate(context.Background(), orders, oneRecord())
			s.ErrorIs(actual, ErrLimit)
			s.NoDirExists(topicPath(dir, orders))
		})
	}
}

// Records no stream would accept create no topic; an existing one is returned
// without the check, as its stream makes it.
func (s *TopicsSuite) TestInvalidRecordsCreateNothing() {
	const maxSize = 100

	tests := []struct {
		name     string
		records  []*storage.Record
		expected error
	}{
		{name: "no records", expected: storage.ErrEmptyRecord},
		{name: "empty payload", records: []*storage.Record{{DedupKey: 1}}, expected: storage.ErrEmptyRecord},
		{name: "no dedup key", records: []*storage.Record{{Bytes: []byte("a")}}, expected: storage.ErrEmptyDedupKey},
		{name: "second is nil", records: append(oneRecord(), nil), expected: storage.ErrNilRecord},
		{name: "too large", records: []*storage.Record{{DedupKey: 1, Bytes: make([]byte, maxSize)}}, expected: wal.ErrRecordTooLarge},
	}

	dir := s.T().TempDir()
	f, _ := s.startFixture(dir, WithMaxRecordSize(maxSize))
	for _, tc := range tests {
		s.Run(tc.name, func() {
			_, actual := f.GetOrCreate(context.Background(), orders, tc.records)
			s.ErrorIs(actual, tc.expected)
			s.NoDirExists(filepath.Join(dir, "topics"))

			_, actual = f.GetOrCreate(context.Background(), Default, tc.records)
			s.NoError(actual)
		})
	}
}

// A caller that has gone away does not leave a half-made topic.
func (s *TopicsSuite) TestCreateIgnoresCancel() {
	f, _ := s.startFixture(s.T().TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	str, err := f.GetOrCreate(ctx, orders, oneRecord())
	s.Require().NoError(err)
	s.True(str.IsStarted())
}

// A directory or WAL that cannot be made fails only that Add: nothing is left
// on disk, the server is not shut down, and the next Add creates the topic.
func (s *TopicsSuite) TestFailedCreate() {
	dir := s.T().TempDir()
	f, _ := s.startFixture(dir, WithMaxTopics(1))

	f.onOpen = func(string) error { return errOpen }
	_, err := f.GetOrCreate(context.Background(), orders, oneRecord())
	s.ErrorIs(err, errOpen)
	s.NoDirExists(topicPath(dir, orders))

	f.onOpen = func(string) error { panic("open boom") }
	s.Panics(func() { _, _ = f.GetOrCreate(context.Background(), orders, oneRecord()) })
	s.NoDirExists(topicPath(dir, orders))

	_, err = f.Get(orders)
	s.ErrorIs(err, ErrNotFound)
	s.Empty(f.failures())

	f.onOpen = nil
	_, err = f.GetOrCreate(context.Background(), orders, oneRecord())
	s.NoError(err)
}

// removeDir also syncs the parent, and reports a sync that fails: a write-only
// parent allows the removal but cannot be opened to sync it.
func (s *TopicsSuite) TestRemoveDirSyncsParent() {
	if os.Geteuid() == 0 {
		s.T().Skip("root ignores directory permissions")
	}

	tests := []struct {
		name     string
		mode     os.FileMode
		expected error
	}{
		{name: "synced", mode: 0o700},
		{name: "sync fails", mode: 0o300, expected: os.ErrPermission},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			parent := s.T().TempDir()
			dir := filepath.Join(parent, "topic")
			s.Require().NoError(os.Mkdir(dir, 0o700))

			s.Require().NoError(os.Chmod(parent, tc.mode))
			actual := removeDir(dir)
			s.Require().NoError(os.Chmod(parent, 0o700))

			s.ErrorIs(actual, tc.expected)
			s.NoDirExists(dir)
		})
	}
}

// A directory that appeared while the server ran is not this Add's to remove.
func (s *TopicsSuite) TestCreateKeepsForeignDirectory() {
	dir := s.T().TempDir()
	f, _ := s.startFixture(dir)
	s.Require().NoError(os.MkdirAll(topicPath(dir, orders), 0o750))

	_, err := f.GetOrCreate(context.Background(), orders, oneRecord())
	s.ErrorIs(err, os.ErrExist)
	s.DirExists(topicPath(dir, orders))
}

// A new topic whose stream does not start shuts the server down. Until then no
// one gets its stream or groups, and no other topic is created.
func (s *TopicsSuite) TestStreamDoesNotStart() {
	tests := []struct {
		name     string
		start    func(name string, str *stream.Stream)
		timeout  time.Duration
		expected error
	}{
		{name: "start fails", timeout: testWait, expected: stream.ErrStopped, start: func(_ string, str *stream.Stream) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_ = str.Start(ctx)
		}},
		{name: "start timeout", timeout: time.Millisecond, expected: context.DeadlineExceeded, start: func(string, *stream.Stream) {}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			f, _ := s.startFixture(dir)
			f.start = tc.start
			f.startTimeout = tc.timeout

			_, err := f.GetOrCreate(context.Background(), orders, oneRecord())
			s.ErrorIs(err, ErrStopping)
			s.Require().Len(f.failures(), 1)
			s.ErrorIs(f.failures()[0], tc.expected)

			_, err = f.Get(orders)
			s.ErrorIs(err, ErrStopping)
			_, err = f.Groups(orders)
			s.ErrorIs(err, ErrStopping)
			_, err = f.GetOrCreate(context.Background(), "other", oneRecord())
			s.ErrorIs(err, ErrStopping)
			s.NoDirExists(topicPath(dir, "other"))
		})
	}
}

// A restart opens every topic with its records and dedup keys, including one
// with the longest name.
func (s *TopicsSuite) TestRestart() {
	dir := s.T().TempDir()
	longest := strings.Repeat("x", MaxNameLen)
	names := []string{Default, orders, "with/slash and ünicode", longest}

	f, stop := s.startFixture(dir)
	for _, name := range names {
		str, err := f.GetOrCreate(context.Background(), name, oneRecord())
		s.Require().NoError(err)
		// The same key in every topic is no duplicate, and IDs start at 1 in each.
		res, err := str.Add(context.Background(), oneRecord())
		s.Require().NoError(err)
		s.Equal(uint64(1), res.AddedRange.First())
	}
	stop()

	f, _ = s.startFixture(dir)
	s.Len(f.opens(), len(names))
	for _, name := range names {
		str, err := f.Get(name)
		s.Require().NoError(err)

		records, err := str.Get(context.Background(), 1, 1, nil)
		s.Require().NoError(err)
		s.Equal([]byte("a"), records[0].Bytes)

		_, err = str.Add(context.Background(), oneRecord())
		s.ErrorIs(err, stream.ErrAllSkipped)
	}
}

func (s *TopicsSuite) TestOpenAllRefuses() {
	tests := []struct {
		name     string
		dirs     []string
		expected error
	}{
		{name: "not hex", dirs: []string{"orders"}, expected: ErrBadDir},
		{name: "odd length", dirs: []string{"6f7"}, expected: ErrBadDir},
		{name: "upper-case hex", dirs: []string{"6F"}, expected: ErrBadDir},
		{name: "more than max topics", dirs: []string{"61", "62", "63"}, expected: ErrTooManyDirs},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			for _, name := range tc.dirs {
				s.Require().NoError(os.MkdirAll(filepath.Join(dir, "topics", name), 0o750))
			}

			f, _ := s.newFixture(dir, WithMaxTopics(2))
			s.ErrorIs(f.OpenAll(context.Background()), tc.expected)
			s.Empty(f.opens())
		})
	}
}

// A file under topics/ is not a topic; a link to a directory is.
func (s *TopicsSuite) TestOpenAllFilesAndLinks() {
	dir := s.T().TempDir()
	s.Require().NoError(os.Mkdir(filepath.Join(dir, "topics"), 0o750))
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "topics", "notes.txt"), nil, 0o600))
	s.Require().NoError(os.Symlink(s.T().TempDir(), topicPath(dir, orders)))

	f, _ := s.startFixture(dir)
	s.Len(f.opens(), 2)
	_, err := f.Get(orders)
	s.NoError(err)
}

// A link that makes two topics one directory opens nothing: the same WAL
// opened twice gives out the same IDs twice and loses records.
func (s *TopicsSuite) TestOpenAllRefusesSameDir() {
	tests := []struct {
		name  string
		links func(dir string) map[string]string
	}{
		{name: "link to the WAL directory", links: func(dir string) map[string]string {
			return map[string]string{orders: dir}
		}},
		{name: "link to another topic", links: func(dir string) map[string]string {
			s.Require().NoError(os.MkdirAll(topicPath(dir, "a"), 0o750))
			return map[string]string{orders: topicPath(dir, "a")}
		}},
		{name: "two links to one directory", links: func(string) map[string]string {
			other := s.T().TempDir()
			return map[string]string{"a": other, orders: other}
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			s.Require().NoError(os.MkdirAll(filepath.Join(dir, "topics"), 0o750))
			for name, target := range tc.links(dir) {
				s.Require().NoError(os.Symlink(target, topicPath(dir, name)))
			}

			f, _ := s.newFixture(dir)
			s.ErrorIs(f.OpenAll(context.Background()), ErrSameDir)
			s.Empty(f.opens())
		})
	}
}

// A link to a missing directory, such as one on a disk that is not mounted,
// opens nothing rather than leaving the topic out or making it empty.
func (s *TopicsSuite) TestOpenAllMissingLinkTarget() {
	dir := s.T().TempDir()
	s.Require().NoError(os.Mkdir(filepath.Join(dir, "topics"), 0o750))
	missing := filepath.Join(s.T().TempDir(), "unmounted", "orders")
	s.Require().NoError(os.Symlink(missing, topicPath(dir, orders)))

	f, _ := s.newFixture(dir)
	err := f.OpenAll(context.Background())
	s.ErrorIs(err, os.ErrNotExist)
	s.ErrorContains(err, topicPath(dir, orders))
	s.Empty(f.opens())
	s.NoDirExists(missing)
}

// At startup a topic that does not load its cache in time, such as one on a
// slow disk, fails WaitForStart with its name; the others start.
func (s *TopicsSuite) TestSlowStart() {
	dir := s.T().TempDir()
	s.Require().NoError(os.MkdirAll(topicPath(dir, orders), 0o750))
	f, _ := s.newFixture(dir)
	f.start = func(name string, str *stream.Stream) {
		if name != orders {
			go func() { _ = str.Start(context.Background()) }()
		}
	}
	s.Require().NoError(f.OpenAll(context.Background()))
	f.RunAll()

	err := f.WaitForStart(context.Background(), 50*time.Millisecond)
	s.ErrorIs(err, context.DeadlineExceeded)
	s.ErrorContains(err, `"orders"`)

	str, err := f.Get(Default)
	s.Require().NoError(err)
	s.NoError(str.WaitForStart(context.Background(), testWait))
}

// A slow disk holds up only the topics on it: while one topic's WAL writer is
// stuck, the others take records and a new topic is created.
func (s *TopicsSuite) TestSlowTopicDelaysOnlyItself() {
	ctx := context.Background()
	dir := s.T().TempDir()
	s.Require().NoError(os.MkdirAll(topicPath(dir, orders), 0o750))

	stuck, release := make(chan struct{}, 1), make(chan struct{})
	f, _ := s.newFixture(dir)
	// Registered after the fixture's, so it runs before the stop.
	var once sync.Once
	unstick := func() { once.Do(func() { close(release) }) }
	s.T().Cleanup(unstick)
	f.now = func(topicDir string) func() time.Time {
		if topicDir != topicPath(dir, orders) {
			return nil
		}

		return func() time.Time {
			select {
			case stuck <- struct{}{}:
			default:
			}
			<-release

			return time.Now()
		}
	}
	s.Require().NoError(f.OpenAll(ctx))
	f.RunAll()
	s.Require().NoError(f.WaitForStart(ctx, testWait))

	slow, err := f.Get(orders)
	s.Require().NoError(err)
	added := make(chan error, 1)
	go func() {
		_, err := slow.Add(ctx, oneRecord())
		added <- err
	}()
	select {
	case <-stuck:
	case <-time.After(testWait):
		s.FailNow("the slow topic's write did not start")
	}

	for _, name := range []string{Default, "other"} {
		str, err := f.GetOrCreate(ctx, name, oneRecord())
		s.Require().NoError(err)
		_, err = str.Add(ctx, oneRecord())
		s.Require().NoError(err, name)
	}
	s.Empty(added, "the slow topic's Add returned while its disk was stuck")

	unstick()
	select {
	case err := <-added:
		s.NoError(err)
	case <-time.After(testWait):
		s.Fail("the slow topic's Add did not return")
	}
}

func (s *TopicsSuite) TestNameOfDir() {
	tests := []struct {
		name     string
		dir      string
		expected string
		ok       bool
	}{
		{name: "valid", dir: "6f7264657273", expected: orders, ok: true},
		{name: "longest", dir: strings.Repeat("78", MaxNameLen), expected: strings.Repeat("x", MaxNameLen), ok: true},
		{name: "too long", dir: strings.Repeat("78", MaxNameLen+1)},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual, ok := nameOfDir(tc.dir)
			s.Equal(tc.ok, ok)
			s.Equal(tc.expected, actual)
		})
	}
}

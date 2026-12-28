// Package topics keeps one stream per topic, each over a WAL directory of its
// own. The topic "" is the WAL directory itself; every other topic is the
// directory topics/<hex of name> in it, or a link there to a directory on
// another disk. No two topics may be one directory.
package topics

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"

	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

const (
	// Default is the name of the topic every request without one goes to.
	Default = ""
	// MaxNameLen is the longest topic name in bytes: its hex fits the 255
	// bytes a file name may have.
	MaxNameLen = 127

	topicsDir = "topics"
	dirMode   = 0o750

	topicField = "topic"
	dirField   = "dir"
)

type (
	// Topic is an open topic: its stream, its consumer groups, and what closes
	// the WAL under them.
	Topic struct {
		Stream *stream.Stream
		Groups *groups.Groups
		Close  func() error
		// failed is set when a new topic's stream did not start: the topic is
		// kept only so Close closes its WAL.
		failed bool
	}

	// Topics is the set of open topics. The default topic and those on disk are
	// opened by OpenAll; the first Add to any other creates it.
	Topics struct {
		dir           string
		maxTopics     int
		maxRecordSize int
		startTimeout  time.Duration
		open          func(ctx context.Context, dir string) (*Topic, error)
		run           func(name string, str *stream.Stream)
		fail          func(err error)
		// stopping is set by StopCreating. It is not guarded by mu, so a
		// shutdown does not wait for a creation in progress.
		stopping atomic.Bool
		// mu guards topics. A creation holds it throughout, so two Adds to a new
		// topic create it once.
		mu     sync.RWMutex
		topics map[string]*Topic
		// beforeCreate, when set, runs in GetOrCreate once it has found no topic,
		// before it takes mu. Only tests set it.
		beforeCreate func()
	}

	Option func(*Topics)
)

// WithDir sets the WAL directory, which is the default topic's.
func WithDir(dir string) Option {
	return func(t *Topics) {
		t.dir = dir
	}
}

// WithMaxTopics sets the most topics there may be besides the default one.
func WithMaxTopics(count int) Option {
	return func(t *Topics) {
		t.maxTopics = count
	}
}

// WithMaxRecordSize sets the WALs' max record size, so an Add no WAL would
// accept creates no topic.
func WithMaxRecordSize(size int) Option {
	return func(t *Topics) {
		t.maxRecordSize = size
	}
}

// WithStartTimeout sets how long the stream of a topic an Add creates may take
// to start. WaitForStart has its own timeout.
func WithStartTimeout(timeout time.Duration) Option {
	return func(t *Topics) {
		t.startTimeout = timeout
	}
}

// WithOpen sets what opens the WAL in dir and builds its stream.
func WithOpen(open func(ctx context.Context, dir string) (*Topic, error)) Option {
	return func(t *Topics) {
		t.open = open
	}
}

// WithRun sets what runs a stream's Start. It must not wait for it, and must
// report an error Start returns as fail does.
func WithRun(run func(name string, str *stream.Stream)) Option {
	return func(t *Topics) {
		t.run = run
	}
}

// WithFail sets what shuts the server down when a new topic's stream does not
// start.
func WithFail(fail func(err error)) Option {
	return func(t *Topics) {
		t.fail = fail
	}
}

func New(opts ...Option) (*Topics, error) {
	t := &Topics{topics: make(map[string]*Topic)}
	for _, opt := range opts {
		opt(t)
	}

	if t.open == nil || t.run == nil || t.fail == nil {
		return nil, ErrNilOption
	}

	return t, nil
}

// OpenAll opens the default topic and every topic on disk, without starting
// their streams. It opens nothing when a directory name is not a topic's or
// there are more than the max topics. After an error, Close closes what it opened.
func (t *Topics) OpenAll(ctx context.Context) error {
	names, err := t.namesOnDisk()
	if err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	for _, name := range append([]string{Default}, names...) {
		topic, err := t.open(ctx, t.topicDir(name))
		if err != nil {
			return fmt.Errorf("open topic %q: %w", name, err)
		}
		t.topics[name] = topic
	}

	return nil
}

// RunAll starts every topic OpenAll opened. Call it once.
func (t *Topics) RunAll() {
	t.mu.RLock()
	defer t.mu.RUnlock()

	for name, topic := range t.topics {
		t.run(name, topic.Stream)
	}
}

// WaitForStart waits until every stream has started, up to timeout for each.
// They load their caches at the same time, so waiting for one also gives the
// others time.
func (t *Topics) WaitForStart(ctx context.Context, timeout time.Duration) error {
	t.mu.RLock()
	defer t.mu.RUnlock()

	for name, topic := range t.topics {
		if err := topic.Stream.WaitForStart(ctx, timeout); err != nil {
			return fmt.Errorf("start topic %q: %w", name, err)
		}
	}

	return nil
}

// Get returns the stream of a topic, or ErrNotFound. It never creates one.
func (t *Topics) Get(name string) (*stream.Stream, error) {
	if len(name) > MaxNameLen {
		return nil, ErrNameTooLong
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	return t.lookup(name)
}

// Groups returns the consumer groups of a topic, or ErrNotFound. It never
// creates a topic.
func (t *Topics) Groups(name string) (*groups.Groups, error) {
	if len(name) > MaxNameLen {
		return nil, ErrNameTooLong
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	if _, err := t.lookup(name); err != nil {
		return nil, err
	}

	return t.topics[name].Groups, nil
}

// Names returns the name of every topic, the default one included, sorted.
func (t *Topics) Names() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return slices.Sorted(maps.Keys(t.topics))
}

// lookup is Get for a caller that holds mu.
func (t *Topics) lookup(name string) (*stream.Stream, error) {
	topic, ok := t.topics[name]
	switch {
	case !ok:
		return nil, ErrNotFound
	case topic.failed:
		return nil, ErrStopping
	default:
		return topic.Stream, nil
	}
}

// GetOrCreate returns the stream records are to be added to, creating the topic
// if there is none. It creates nothing for records the stream would refuse.
// A creation that has begun is not cut short by ctx.
func (t *Topics) GetOrCreate(ctx context.Context, name string, records []*storage.Record) (*stream.Stream, error) {
	str, err := t.Get(name)
	if !errors.Is(err, ErrNotFound) {
		return str, err
	}

	if err := storage.CheckRecords(records, t.maxRecordSize); err != nil {
		return nil, err
	}

	if t.beforeCreate != nil {
		t.beforeCreate()
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	// Another Add may have created it since Get.
	if str, err := t.lookup(name); !errors.Is(err, ErrNotFound) {
		return str, err
	}

	if t.stopping.Load() {
		return nil, ErrStopping
	}

	// The default topic is in the map and does not count.
	if len(t.topics)-1 >= t.maxTopics {
		return nil, ErrLimit
	}

	return t.create(context.WithoutCancel(ctx), name)
}

// create makes, opens and starts a topic; the caller holds mu. When the
// directory or the WAL cannot be made, it leaves no directory behind. When the
// stream does not start, it shuts the server down.
func (t *Topics) create(ctx context.Context, name string) (*stream.Stream, error) {
	topic, err := t.make(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("create topic %q: %w", name, err)
	}

	// In the map before it has started, so Close closes its WAL either way. No
	// one can look it up until the caller releases mu.
	t.topics[name] = topic
	t.run(name, topic.Stream)

	if err := topic.Stream.WaitForStart(ctx, t.startTimeout); err != nil {
		err = fmt.Errorf("start topic %q: %w", name, err)
		topic.failed = true
		t.stopping.Store(true)
		t.fail(err)

		return nil, fmt.Errorf("%w: %w", ErrStopping, err)
	}

	sharedlog.Info("topics: created", logger.StringField(topicField, name), logger.StringField(dirField, t.topicDir(name)))

	return topic.Stream, nil
}

// make makes the directory of a new topic and opens its WAL. If either fails,
// or panics, it removes the directory.
func (t *Topics) make(ctx context.Context, name string) (topic *Topic, err error) {
	parent := filepath.Join(t.dir, topicsDir)
	if err := os.Mkdir(parent, dirMode); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, err
	}

	// Mkdir, not MkdirAll: a directory already there was not made by this call,
	// so it must not be removed. A new directory is no other topic's either.
	dir := t.topicDir(name)
	if err := os.Mkdir(dir, dirMode); err != nil {
		return nil, err
	}

	defer func() {
		if topic != nil {
			return
		}

		if errRemove := removeDir(dir); errRemove != nil {
			sharedlog.Error(fmt.Errorf("topics: remove the directory of a failed creation: %w", errRemove))
		}
	}()

	// The WAL syncs only its own directory. Without these a power loss could
	// take the topic's directory, and the records already confirmed in it.
	if err := errors.Join(syncDir(parent), syncDir(t.dir)); err != nil {
		return nil, err
	}

	return t.open(ctx, dir)
}

// StopCreating makes every later creation fail with ErrStopping. It does not
// wait for one in progress, which finishes. Existing topics are not affected.
func (t *Topics) StopCreating() {
	t.stopping.Store(true)
}

// Stop stops every stream, waiting for each until ctx ends.
func (t *Topics) Stop(ctx context.Context) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	for _, topic := range t.topics {
		topic.Stream.Stop(ctx)
	}
}

// Close closes every WAL. Call it once nothing uses the streams.
func (t *Topics) Close() error {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var errs []error
	for name, topic := range t.topics {
		if err := topic.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close topic %q: %w", name, err))
		}
	}

	return errors.Join(errs...)
}

func (t *Topics) topicDir(name string) string {
	if name == Default {
		return t.dir
	}

	return filepath.Join(t.dir, topicsDir, hex.EncodeToString([]byte(name)))
}

// namesOnDisk returns the topics that have a directory under topics/. Other
// files in it are ignored. A topic whose directory is the WAL directory or
// another topic's is refused: one WAL opened twice loses records.
func (t *Topics) namesOnDisk() ([]string, error) {
	parent := filepath.Join(t.dir, topicsDir)
	entries, err := os.ReadDir(parent)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	walDir, err := os.Stat(t.dir)
	if err != nil {
		return nil, err
	}
	dirs := map[string]fs.FileInfo{t.dir: walDir}

	var names []string
	for _, entry := range entries {
		// Stat follows a link, so a topic may live on another disk. A link
		// whose target is missing fails, rather than the topic being left out.
		path := filepath.Join(parent, entry.Name())
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			continue
		}

		name, ok := nameOfDir(entry.Name())
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrBadDir, path)
		}
		if other, same := sameDir(dirs, info); same {
			return nil, fmt.Errorf("%w: %s and %s", ErrSameDir, path, other)
		}
		dirs[path] = info
		names = append(names, name)
	}

	if len(names) > t.maxTopics {
		return nil, fmt.Errorf("%w: %d topics, max_topics is %d", ErrTooManyDirs, len(names), t.maxTopics)
	}

	return names, nil
}

// sameDir returns the path in dirs that is the directory info is, whatever
// links lead to either.
func sameDir(dirs map[string]fs.FileInfo, info fs.FileInfo) (path string, ok bool) {
	for path, other := range dirs {
		if os.SameFile(info, other) {
			return path, true
		}
	}

	return "", false
}

// nameOfDir returns the topic whose directory is called dir. Encoding the name
// back refuses upper-case hex, which would be a second directory for the same topic.
func nameOfDir(dir string) (name string, ok bool) {
	decoded, err := hex.DecodeString(dir)
	if err != nil || len(decoded) > MaxNameLen || hex.EncodeToString(decoded) != dir {
		return "", false
	}

	return string(decoded), true
}

// removeDir removes dir and syncs its parent. Without the sync a power loss
// could bring the directory back, and the next start would open it as a topic.
func removeDir(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}

	return syncDir(filepath.Dir(dir))
}

func syncDir(dir string) error {
	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return err
	}

	return errors.Join(d.Sync(), d.Close())
}

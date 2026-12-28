package main

import (
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"

	"github.com/barnowlsnest/stratus/cmd/app/config"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/topics"
	stratusclient "github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const (
	workersGroup = "workers"
	// workersFile is workersGroup's file in a topic's directory.
	workersFile = "groups/776f726b657273"
)

// topicGroups returns the groups of a topic.
func (s *TopicsSuite) topicGroups(all *topics.Topics, topic string) *groups.Groups {
	s.T().Helper()

	actual, err := all.Groups(topic)
	s.Require().NoError(err)

	return actual
}

// writeGroup writes a whole file of workersGroup at position into a topic's
// directory, and returns its path.
func (s *TopicsSuite) writeGroup(topicDir string, position uint64) string {
	s.T().Helper()

	path := filepath.Join(topicDir, workersFile)
	line := fmt.Sprintf(`{"version":1,"position":%d,"removed_records":0}`, position)
	sum := crc32.Checksum([]byte(line), crc32.MakeTable(crc32.Castagnoli))
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o750))
	s.Require().NoError(os.WriteFile(path, fmt.Appendf(nil, "%s\n%08x\n", line, sum), 0o600))

	return path
}

// A restart brings back each topic's own groups, also those of a topic an Add
// created, and one that has acked every record.
func (s *TopicsSuite) TestGroupsAfterRestart() {
	dir := s.T().TempDir()

	s.Run("first run", func() {
		all, _, conn := s.serve(dir, 1)
		client := stratusclient.New(conn)
		for topic, acked := range map[string][]uint64{topics.Default: {1, 2, 3}, ordersTopic: {2}} {
			_, err := client.Add(context.Background(), inputs(1, 2, 3), stratusclient.WithTopic(topic))
			s.Require().NoError(err)

			topicGroups := s.topicGroups(all, topic)
			member, err := topicGroups.Join(context.Background(), workersGroup, 0, 1, time.Hour)
			s.Require().NoError(err)
			member.Leave()
			s.Require().NoError(topicGroups.Ack(context.Background(), workersGroup, acked))
		}
	})

	s.Run("second run", func() {
		all, _, _ := s.serve(dir, 1)
		s.Equal([]groups.Info{{Name: workersGroup, Position: 3}}, s.topicGroups(all, topics.Default).List())
		s.Equal([]groups.Info{{Name: workersGroup, Lag: 2, AckedAhead: 1}}, s.topicGroups(all, ordersTopic).List())
	})
}

// Looking up the groups of a topic never creates it.
func (s *TopicsSuite) TestGroupsOfNoTopic() {
	dir := s.T().TempDir()
	all, _, _ := s.serve(dir, 1)

	_, err := all.Groups(ordersTopic)
	s.ErrorIs(err, topics.ErrNotFound)
	_, err = all.Groups(strings.Repeat("x", topics.MaxNameLen+1))
	s.ErrorIs(err, topics.ErrNameTooLong)
	s.NoDirExists(filepath.Join(dir, "topics"))
}

// The groups get the limits of the settings, 2 groups and 4 unacked records
// here, and follow the topic's range.
func (s *TopicsSuite) TestGroupsUseSettingsAndRange() {
	ctx := context.Background()
	all, _, conn := s.serve(s.T().TempDir(), 0)
	client := stratusclient.New(conn)
	_, err := client.Add(ctx, inputs(1, 2, 3, 4, 5, 6))
	s.Require().NoError(err)
	defaultGroups := s.topicGroups(all, topics.Default)

	member, err := defaultGroups.Join(context.Background(), workersGroup, 0, 100, time.Hour)
	s.Require().NoError(err)
	defer member.Leave()
	from, to, err := member.Next(ctx, 100, nil, nil)
	s.Require().NoError(err)
	s.Equal([2]uint64{1, 4}, [2]uint64{from, to})

	other, err := defaultGroups.Join(context.Background(), "other", 0, 1, time.Hour)
	s.Require().NoError(err)
	other.Leave()
	_, err = defaultGroups.Join(context.Background(), "third", 0, 1, time.Hour)
	s.ErrorIs(err, groups.ErrLimit)

	s.ErrorIs(defaultGroups.Ack(context.Background(), workersGroup, []uint64{7}), groups.ErrOutOfRange)

	_, err = client.Delete(ctx, 3)
	s.Require().NoError(err)
	s.Equal([]groups.Info{
		{Name: "other", Position: 2, Lag: 4, Removed: 2},
		{Name: workersGroup, Position: 2, Lag: 4, Held: 2, Members: 1, Removed: 2},
	}, defaultGroups.List())
}

// A record in the WAL that cannot be read yet cannot be acked either. Here the
// stream has stopped, so the record never becomes readable.
func (s *TopicsSuite) TestUnreadableRecordIsNotAcked() {
	ctx := context.Background()
	all, _, _ := s.serve(s.T().TempDir(), 0)
	defaultGroups := s.topicGroups(all, topics.Default)
	member, err := defaultGroups.Join(context.Background(), workersGroup, 0, 1, time.Hour)
	s.Require().NoError(err)
	member.Leave()

	all.Stop(ctx)
	str, err := all.Get(topics.Default)
	s.Require().NoError(err)
	_, err = str.Add(ctx, []*storage.Record{{DedupKey: 1, Bytes: []byte("a")}})
	s.Require().NoError(err)
	s.Equal(uint64(1), str.Info().FSRecords)

	s.ErrorIs(defaultGroups.Ack(context.Background(), workersGroup, []uint64{1}), groups.ErrOutOfRange)
}

// run refuses to start over a group's file that is damaged or past the end of
// its topic, or over more groups than max_groups, and names what is wrong.
func (s *TopicsSuite) TestRunRefusesBadGroups() {
	tests := []struct {
		name      string
		topicDir  string
		maxGroups string
		setup     func(topicDir string) (named string)
		expected  error
	}{
		{name: "damaged", maxGroups: "16", expected: groups.ErrBadFile, setup: func(topicDir string) string {
			path := s.writeGroup(topicDir, 0)
			s.Require().NoError(os.WriteFile(path, []byte("{}"), 0o600))

			return path
		}},
		{name: "past the end", maxGroups: "16", expected: groups.ErrBadFile, setup: func(topicDir string) string {
			return s.writeGroup(topicDir, 1)
		}},
		{name: "in a named topic", topicDir: ordersDir, maxGroups: "16", expected: groups.ErrBadFile, setup: func(topicDir string) string {
			return s.writeGroup(topicDir, 1)
		}},
		{name: "groups off", maxGroups: "0", expected: groups.ErrTooManyFiles, setup: func(topicDir string) string {
			return filepath.Dir(s.writeGroup(topicDir, 0))
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			dir := s.T().TempDir()
			named := tc.setup(filepath.Join(dir, tc.topicDir))
			s.setRunConfig(map[string]string{"WAL_DIR": dir, "PORT": "0", "MAX_GROUPS": tc.maxGroups})

			result := make(chan error, 1)
			go func() { result <- run() }()
			err := s.waitRun(result)
			s.ErrorIs(err, tc.expected)
			s.ErrorContains(err, named)
		})
	}
}

// A topic whose groups cannot be loaded leaves no WAL open: synctest fails the
// test if the WAL's goroutines still run at its end.
func (s *TopicsSuite) TestBadGroupsCloseWAL() {
	dir := s.T().TempDir()
	s.writeGroup(dir, 1)
	quiet := logger.New(logger.Config{Level: logger.FatalLevel, Format: logger.TextFormat, Output: io.Discard})

	synctest.Test(s.T(), func(*testing.T) {
		_, err := openTopic(context.Background(), dir, &config.Config{MaxGroups: 1, MaxGroupUnacked: 1, WALMaxRecordSize: 1 << 10}, quiet)
		s.ErrorIs(err, groups.ErrBadFile)
	})
}

// max_groups is 16 and max_group_unacked 512 unless set.
func (s *TopicsSuite) TestGroupSettings() {
	tests := []struct {
		name        string
		env         map[string]string
		expected    [2]int
		expectedErr error
	}{
		{name: "unset", expected: [2]int{16, 512}},
		{name: "set", env: map[string]string{"MAX_GROUPS": "0", "MAX_GROUP_UNACKED": "1"}, expected: [2]int{0, 1}},
		{name: "max_groups negative", env: map[string]string{"MAX_GROUPS": "-1"}, expectedErr: config.ErrInvalidMaxGroups},
		{name: "max_group_unacked zero", env: map[string]string{"MAX_GROUP_UNACKED": "0"}, expectedErr: config.ErrInvalidMaxGroupUnacked},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			s.setRunConfig(map[string]string{"WAL_DIR": s.T().TempDir()})
			s.setRunConfig(tc.env)

			cfg, err := config.Load()
			if tc.expectedErr != nil {
				s.ErrorIs(err, tc.expectedErr)
				return
			}
			s.Require().NoError(err)
			s.Equal(tc.expected, [2]int{cfg.MaxGroups, cfg.MaxGroupUnacked})
		})
	}
}

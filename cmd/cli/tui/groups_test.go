package tui

import (
	"context"
	"errors"
	"time"

	"charm.land/lipgloss/v2"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const workers = "workers"

// plain is what m shows, without colors.
func plain(m *Model) string { return ansi.Strip(m.View().Content) }

// groupModel shows the groups of a real server's stream of count records.
func (s *SeedSuite) groupModel(count int) *Model {
	s.T().Helper()

	ctx, cancel := context.WithCancel(context.Background())
	client := s.startServer(count, 100)
	s.T().Cleanup(cancel)
	m := NewModel(ctx, client, &options.Options{})
	m.Update(tea.WindowSizeMsg{Width: 140, Height: 32})
	step(m, press(m, keyGroups))

	return m
}

// join starts the group workers and returns the wait for its first record.
func (s *SeedSuite) join(m *Model, maxUnacked, ackTimeout string) tea.Cmd {
	s.T().Helper()

	next := step(m, submitForm(m, keyNewGroup, workers, "", maxUnacked, ackTimeout))
	s.Require().NotNil(next, m.status.text)

	return next
}

func (s *SeedSuite) heldIDs(m *Model) []uint64 {
	s.T().Helper()
	s.Require().NotNil(m.reading)

	return recordIDs(m.reading.held)
}

// The group screens join a group, ack and nack its records, and move and delete
// it, against a real server.
func (s *SeedSuite) TestGroupScreens() {
	m := s.groupModel(4)
	s.Contains(plain(m), "│  no groups, [n] starts one")

	next := s.join(m, "2", "1h")
	next = step(m, next)
	next = step(m, next)
	s.Equal([]uint64{1, 2}, s.heldIDs(m))
	s.Contains(m.View().Content, "GROUP ▏ workers ▏ READING ▏ held 2")

	// The arrows choose the record; acking it makes room for the next.
	press(m, keyDown)
	step(m, press(m, keyAck))
	s.Equal(status{text: "acked #2", level: statusOK}, m.status)
	next = step(m, next)
	s.Equal([]uint64{1, 3}, s.heldIDs(m))

	// A nacked record leaves the screen and comes again.
	step(m, submitForm(m, keyNack, ""))
	s.Equal(status{text: "nacked #1", level: statusOK}, m.status)
	next = step(m, next)
	s.Equal([]uint64{3, 1}, s.heldIDs(m))

	step(m, press(m, keyAckAll))
	s.Equal("acked 2 records", m.status.text)
	step(m, next)
	s.Equal([]uint64{4}, s.heldIDs(m))

	// The group cannot be moved or deleted while this member reads it.
	info := func() stratusv1.GroupInfo {
		infos, err := m.client.ListGroups(context.Background())
		s.Require().NoError(err)
		s.Require().Len(infos, 1)

		return infos[0]
	}
	s.Equal(uint64(1), info().Members)
	press(m, keyEscape)
	s.Require().Eventually(func() bool { return info().Members == 0 }, callTimeout, time.Millisecond)

	step(m, m.fetchGroups())
	s.Contains(m.View().Content, "at #3 ▏ lag 1 ▏ held 0 ▏ members 0")
	step(m, step(m, submitForm(m, keyMoveGroup, "2")))
	s.Equal("group workers moved to #2", m.status.text)
	s.Contains(m.View().Content, "at #1 ▏ lag 3")

	step(m, step(m, submitForm(m, keyEnter, "1", "1h")))
	s.Equal([]uint64{2}, s.heldIDs(m))
	press(m, keyEscape)
	s.Require().Eventually(func() bool { return info().Members == 0 }, callTimeout, time.Millisecond)

	s.Nil(submitForm(m, keyDeleteGroup, "no"))
	s.Equal("type yes to confirm", m.status.text)
	press(m, keyEscape)
	step(m, step(m, submitForm(m, keyDeleteGroup, "yes")))
	s.Equal("group workers deleted", m.status.text)
	s.Contains(m.View().Content, "no groups")

	press(m, keyEscape)
	s.Contains(m.View().Content, "STREAM ▏")
}

// The open list is asked for again on every tick, and not once it is closed.
func (s *SeedSuite) TestGroupsRefresh() {
	m := s.groupModel(1)
	asked := func() bool {
		_, cmd := m.Update(tickMsg{})
		batch, ok := cmd().(tea.BatchMsg)
		s.Require().True(ok)
		// The last one waits for the next tick.
		for _, cmd := range batch[:len(batch)-1] {
			if msg, ok := cmd().(sessionMsg); ok {
				if _, ok = msg.msg.(groupsMsg); ok {
					return true
				}
			}
		}

		return false
	}

	s.True(asked())
	press(m, keyEscape)
	s.False(asked())
}

// A read the server ends says why and shows no record as held.
func (s *SeedSuite) TestGroupReadEnds() {
	m := s.groupModel(1)
	next := step(m, s.join(m, "1", "50ms"))
	s.Equal([]uint64{1}, s.heldIDs(m))

	s.Nil(step(m, next))
	s.Empty(m.reading.held)
	s.Equal(statusFail, m.status.level)
	s.Contains(m.View().Content, "the read ended: groups: ack timeout passed")
	s.Nil(press(m, keyAck))
}

// A record whose ack or nack fails is shown as held again, once.
func (s *SeedSuite) TestFailedAckPutsBack() {
	for _, tc := range []struct {
		name        string
		send        func(m *Model) tea.Cmd
		redelivered bool
		expected    string
	}{
		{name: "ack", send: func(m *Model) tea.Cmd { return press(m, keyAck) }, expected: "ack of #1 failed: disk"},
		{name: "ack, came again meanwhile", send: func(m *Model) tea.Cmd { return press(m, keyAckAll) }, redelivered: true,
			expected: "ack of #1 failed: disk"},
		{name: "nack", send: func(m *Model) tea.Cmd { return submitForm(m, keyNack, "") }, expected: "nack of #1 failed: disk"},
	} {
		s.Run(tc.name, func() {
			svc := newTopicServer(map[string][]string{"": {"a"}})
			svc.failWrites = true
			m := s.topicModel(svc)
			press(m, keyGroups)
			step(m, s.join(m, "1", "1h"))
			record := m.reading.held[0]

			sent := tc.send(m)
			s.Empty(m.reading.held)
			if tc.redelivered {
				m.reading.hold(record)
			}
			step(m, sent)
			s.Equal([]uint64{1}, s.heldIDs(m))
			s.Equal(status{text: tc.expected, level: statusFail}, m.status)
		})
	}
}

// Once the read has ended its records may be another member's, so a nack form
// still open sends nothing.
func (s *SeedSuite) TestNackAfterReadEnded() {
	svc := newTopicServer(map[string][]string{"": {"a"}})
	m := s.topicModel(svc)
	press(m, keyGroups)
	step(m, s.join(m, "1", "1h"))
	press(m, keyNack)
	m.Update(groupRecordMsg{read: m.reading, ended: true, err: errors.New("ack timeout passed")})

	s.Nil(press(m, keyEnter))
	s.Equal(status{text: "#1 not nacked: the read ended", level: statusFail}, m.status)
}

// Whatever the terminal's height, the field being typed in is on the screen.
func (s *SeedSuite) TestFormShowsFocusedField() {
	for _, height := range []int{14, 24, 28, 32} {
		m := NewModel(s.T().Context(), nil, &options.Options{})
		m.Update(tea.WindowSizeMsg{Width: 100, Height: height})
		press(m, keyGroups)
		press(m, keyNewGroup)
		for _, typed := range []string{"name", "11", "22", "33s"} {
			m.form.fields[m.form.focused].input.SetValue(typed)
			s.Contains(plain(m), "▓ "+typed, "%d rows", height)
			s.Contains(plain(m), "▶ "+m.form.fields[m.form.focused].label)
			s.Equal(height, lipgloss.Height(m.View().Content))
			press(m, keyTab)
		}
	}
}

// Names that differ only at their ends can be told apart, in the list and when
// one is about to be deleted.
func (s *SeedSuite) TestLongGroupNames() {
	m := NewModel(s.T().Context(), nil, &options.Options{})
	m.Update(tea.WindowSizeMsg{Width: 100, Height: 24})
	press(m, keyGroups)
	names := []string{"notifications-service-email", "notifications-service-sms"}
	m.Update(groupsMsg{infos: []stratusv1.GroupInfo{{Name: names[0]}, {Name: names[1]}}})
	for _, name := range names {
		s.Contains(plain(m), name)
	}

	press(m, keyDown, keyDeleteGroup)
	s.Contains(m.status.text, names[1])
}

// The help bar names what enter does where the focus is.
func (s *SeedSuite) TestGroupHelp() {
	m := NewModel(s.T().Context(), nil, &options.Options{})
	m.Update(tea.WindowSizeMsg{Width: 140, Height: 30})
	press(m, keyGroups)
	s.Contains(plain(m), "enter read")
	press(m, "d", keyEscape)
	s.Contains(plain(m), "enter run")
}

// A form acts on the group that was selected when it opened, though the list
// changes behind it.
func (s *SeedSuite) TestGroupFormKeepsGroup() {
	m := NewModel(s.T().Context(), nil, &options.Options{})
	m.Update(tea.WindowSizeMsg{Width: 140, Height: 30})
	press(m, keyGroups)
	list := func(names ...string) {
		infos := make([]stratusv1.GroupInfo, 0, len(names))
		for _, name := range names {
			infos = append(infos, stratusv1.GroupInfo{Name: name})
		}
		m.Update(groupsMsg{infos: infos})
	}

	m.Update(groupsMsg{infos: []stratusv1.GroupInfo{{Name: "a", Delayed: 5, RemovedRecords: 7}}})
	s.Contains(plain(m), "members 0 ▏ delayed 5 ▏ removed 7")

	list("a", "b", "c")
	press(m, keyDown)
	press(m, keyDeleteGroup)
	list("0", "a", "b", "c")
	s.Equal("b", m.form.group)
	s.Equal(2, m.groups.selected, "the same group stays selected")
	m.Update(groupsMsg{err: errors.New("timeout")})
	list("a", "b", "c")
	s.Equal(1, m.groups.selected, "also after a failed refresh")
	list("0")
	s.Equal("b", m.form.group)
	s.Zero(m.groups.selected)
	press(m, keyEscape)

	list()
	for _, key := range []string{keyEnter, keyMoveGroup, keyDeleteGroup} {
		press(m, key)
		s.Nil(m.form, "nothing is selected")
	}
}

// Leaving the screen in any way leaves the group, and a late answer of the read
// changes nothing.
func (s *SeedSuite) TestLeavingGroup() {
	for name, leave := range map[string]func(m *Model){
		"escape":       func(m *Model) { press(m, keyEscape) },
		"search":       func(m *Model) { submitForm(m, keyFind, "1h") },
		"other topic":  func(m *Model) { submitForm(m, keyTopic, ordersTopic) },
		"group screen": func(m *Model) { press(m, keyGroups) },
	} {
		s.Run(name, func() {
			m := s.groupModel(2)
			next := step(m, s.join(m, "1", "1h"))
			read := m.reading

			leave(m)
			s.Nil(m.reading)
			before := m.status
			s.Nil(step(m, next))
			s.Equal(before, m.status)
			for range read.tail.Records() {
			}
			s.Error(read.tail.Err())
		})
	}
}

// The topic form offers the server's topics. The arrows choose one by its exact
// name, though the input cannot show every character, and typing drops the choice.
func (s *SeedSuite) TestChooseTopic() {
	m := s.groupModel(1)

	open := func() {
		step(m, press(m, keyTopic))
		actual := m.View().Content
		s.Contains(actual, "TOPICS ▏ 3")
		s.Contains(actual, "DEFAULT STREAM")
		s.Contains(actual, "a·b")
	}

	open()
	press(m, keyDown)
	press(m, keyDown)
	press(m, keyEnter)
	s.Equal("a\tb", m.session.topic)

	open()
	press(m, keyUp)
	press(m, keyEnter)
	s.Equal(ordersTopic, m.session.topic)

	open()
	press(m, keyDown)
	press(m, keyEnter)
	s.Empty(m.session.topic)

	open()
	press(m, keyUp)
	press(m, "2")
	press(m, keyEnter)
	s.Equal("orders2", m.session.topic)

	// A list asked for by an earlier form does not move the choice.
	open()
	press(m, keyUp)
	m.Update(topicsMsg{names: []string{"", "a", "b"}})
	press(m, keyEnter)
	s.Equal(ordersTopic, m.session.topic)

	// Without the list a name can still be typed.
	press(m, keyTopic)
	m.Update(topicsMsg{err: errors.New("unknown method ListTopics")})
	s.Contains(m.View().Content, "topics unavailable: unknown method ListTopics")
	press(m, keyDown)
	m.form.fields[0].input.SetValue("typed")
	press(m, keyEnter)
	s.Equal("typed", m.session.topic)
}

// The group and topic lists keep the frame's size and the selected row in view.
func (s *SeedSuite) TestListsFitTerminal() {
	for _, size := range []tea.WindowSizeMsg{{Width: 100, Height: 24}, {Width: 70, Height: 14}} {
		m := NewModel(s.T().Context(), nil, &options.Options{})
		m.Update(size)
		check := func() {
			actual := m.View().Content
			s.Equal(size.Height, lipgloss.Height(actual))
			s.LessOrEqual(lipgloss.Width(actual), size.Width)
			s.Contains(actual, "name-39")
		}

		names := make([]string, 0, 40)
		infos := make([]stratusv1.GroupInfo, 0, 40)
		for i := range 40 {
			names = append(names, "name-"+string(rune('0'+i/10))+string(rune('0'+i%10)))
			infos = append(infos, stratusv1.GroupInfo{Name: names[i], Lag: 1 << 40})
		}

		press(m, keyGroups)
		m.Update(groupsMsg{infos: infos})
		press(m, keyUp)
		check()
		press(m, keyTopic)
		m.Update(topicsMsg{names: names})
		press(m, keyUp)
		check()
	}
}

package tui

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// Keys of the group screens.
const (
	keyNewGroup    = "n"
	keyMoveGroup   = "m"
	keyDeleteGroup = "x"
	keyAck         = "y"
	keyAckAll      = "Y"
	keyNack        = "u"

	answerYes = "yes"
)

// groupList is the consumer groups of the topic, refreshed every infoInterval.
type groupList struct {
	infos []stratusv1.GroupInfo
	err   error
	// name is the selected group. It is kept while a failed refresh leaves the
	// list empty.
	name     string
	selected int
	loaded   bool
}

// groupRead is one membership in a group, from joining it to leaving it.
type groupRead struct {
	name string
	// stop leaves the group.
	stop context.CancelFunc
	tail *stratusv1.Tail
	// held are the records this member got and has neither acked nor nacked.
	held     []stratusv1.OutputRecord
	selected int
	received uint64
	err      error
	ended    bool
}

// groupsMsg carries a fresh list of the groups.
type groupsMsg struct {
	infos []stratusv1.GroupInfo
	err   error
}

// groupOpenMsg reports whether the read of a group could be started.
type groupOpenMsg struct {
	read *groupRead
	tail *stratusv1.Tail
	err  error
}

// groupRecordMsg carries one record of a read, or its end.
type groupRecordMsg struct {
	read   *groupRead
	record stratusv1.OutputRecord
	err    error
	ended  bool
}

// groupWriteMsg reports the outcome of a command that changes a group.
type groupWriteMsg struct {
	// done and failed say what was done, or could not be.
	done   string
	failed string
	err    error
	// read and records are what an ack or nack was for.
	read    *groupRead
	records []stratusv1.OutputRecord
}

func (msg *groupWriteMsg) outcome() status {
	if msg.err != nil {
		return status{text: msg.failed + " failed: " + reason(msg.err), level: statusFail}
	}

	return status{text: msg.done, level: statusOK}
}

// groupForm is the form of a command of the group screens.
func groupForm(kind commandKind) form {
	const (
		labelMaxUnacked = "MAX UNACKED"
		labelAckTimeout = "ACK TIMEOUT"
	)
	limits := []field{
		{label: labelMaxUnacked, placeholder: "most records held at once", numeric: true},
		{label: labelAckTimeout, placeholder: "30s, 5m", isDuration: true},
	}

	switch kind {
	case cmdNewGroup:
		return form{kind: kind, title: "NEW GROUP", fields: append([]field{
			{label: "GROUP", placeholder: "name", maxBytes: maxGroupBytes},
			{label: "START ID", placeholder: "empty: first record", numeric: true, optional: true},
		}, limits...)}
	case cmdReadGroup:
		return form{kind: kind, title: "READ", fields: limits}
	case cmdNack:
		return form{kind: kind, title: "NACK", fields: []field{
			{label: "DELAY", placeholder: "empty: none", isDuration: true, optional: true},
		}}
	case cmdMoveGroup:
		return form{kind: kind, title: "MOVE", fields: []field{
			{label: "NEXT ID", placeholder: "next record it gets", numeric: true},
		}}
	default:
		return form{kind: kind, title: "DELETE GROUP", fields: []field{
			{label: "CONFIRM", placeholder: "type " + answerYes, isYes: true},
		}}
	}
}

// openGroups shows the groups in place of the live stream, which keeps filling
// behind them.
func (m *Model) openGroups() tea.Cmd {
	m.closeGroups()
	m.found = nil
	m.groups = &groupList{}
	m.zone = zoneStream
	m.status = status{text: "consumer groups of " + topicName(m.session.topic), level: statusIdle}

	return m.fetchGroups()
}

// closeGroups leaves the group being read and closes the list.
func (m *Model) closeGroups() {
	m.leaveGroup()
	m.groups = nil
}

// leaveGroup ends the read. What it holds goes to other members.
func (m *Model) leaveGroup() {
	if m.reading != nil {
		m.reading.stop()
		m.reading = nil
	}
}

func (m *Model) fetchGroups() tea.Cmd {
	if m.groups == nil {
		return nil
	}

	ctx, topic := m.session.ctx(), m.session.topic

	return m.send(func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		infos, err := m.client.ListGroups(callCtx, stratusv1.WithTopic(topic))

		return groupsMsg{infos: infos, err: err}
	})
}

// joinGroup starts a read of a group and shows its records.
func (m *Model) joinGroup(name string, startID, maxUnacked uint64, ackTimeout time.Duration) tea.Cmd {
	m.leaveGroup()
	ctx, stop := context.WithCancel(m.session.ctx())
	read := &groupRead{name: name, stop: stop}
	m.reading = read
	m.zone = zoneStream
	m.status = status{text: "joining " + groupName(name) + "…", level: statusBusy}
	topic := m.session.topic

	return m.send(func() tea.Msg {
		tail, err := m.client.ReadGroup(ctx, name, startID, maxUnacked, ackTimeout, stratusv1.WithTopic(topic))

		return groupOpenMsg{read: read, tail: tail, err: err}
	})
}

// nextRecord waits for the next record of read.
func (m *Model) nextRecord(read *groupRead) tea.Cmd {
	tail := read.tail

	return m.send(func() tea.Msg {
		record, ok := <-tail.Records()
		if !ok {
			return groupRecordMsg{read: read, ended: true, err: tail.Err()}
		}

		return groupRecordMsg{read: read, record: record}
	})
}

// writeGroup runs call, which goes on when the topic is switched.
func (m *Model) writeGroup(result *groupWriteMsg, call func(ctx context.Context, topic stratusv1.CallOption) error) tea.Cmd {
	ctx, topic := m.ctx(), stratusv1.WithTopic(m.session.topic)
	m.status = status{text: result.failed + "…", level: statusBusy}

	return m.send(func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()
		result.err = call(callCtx, topic)

		return result
	})
}

func (m *Model) ack(records []stratusv1.OutputRecord) tea.Cmd {
	read, ids := m.reading, recordIDs(records)
	read.drop(ids)

	return m.writeGroup(
		&groupWriteMsg{done: "acked " + describe(ids), failed: "ack of " + describe(ids), read: read, records: records},
		func(ctx context.Context, topic stratusv1.CallOption) error {
			return m.client.AckGroup(ctx, read.name, ids, topic)
		})
}

func (m *Model) nack(name string, records []stratusv1.OutputRecord, delay time.Duration) tea.Cmd {
	read, ids := m.reading, recordIDs(records)
	// Another member may hold them by now, and a nack would take them from it.
	if read == nil || read.ended {
		m.status = status{text: describe(ids) + " not nacked: the read ended", level: statusFail}

		return nil
	}
	read.drop(ids)

	return m.writeGroup(
		&groupWriteMsg{done: "nacked " + describe(ids), failed: "nack of " + describe(ids), read: read, records: records},
		func(ctx context.Context, topic stratusv1.CallOption) error {
			return m.client.NackGroup(ctx, name, ids, delay, topic)
		})
}

// submitGroup runs a form of the group screens. The form checked its values.
func (m *Model) submitGroup(sent *form, values []string) tea.Cmd {
	number := func(i int) uint64 {
		n, _ := strconv.ParseUint(values[i], 10, 64)

		return n
	}
	duration := func(i int) time.Duration {
		d, _ := time.ParseDuration(values[i])

		return d
	}

	name := groupName(sent.group)
	switch sent.kind {
	case cmdNewGroup:
		return m.joinGroup(values[0], number(1), number(2), duration(3))
	case cmdReadGroup:
		return m.joinGroup(sent.group, 0, number(0), duration(1))
	case cmdNack:
		return m.nack(sent.group, sent.records, duration(0))
	case cmdMoveGroup:
		nextID := number(0)

		return m.writeGroup(&groupWriteMsg{done: fmt.Sprintf("%s moved to #%d", name, nextID), failed: "move of " + name},
			func(ctx context.Context, topic stratusv1.CallOption) error {
				return m.client.SetGroupPosition(ctx, sent.group, nextID, topic)
			})
	case cmdDeleteGroup:
		return m.writeGroup(&groupWriteMsg{done: name + " deleted", failed: "delete of " + name},
			func(ctx context.Context, topic stratusv1.CallOption) error {
				return m.client.DeleteGroup(ctx, sent.group, topic)
			})
	default:
		return nil
	}
}

// handleGroupMsg handles the messages of the group screens and the topic form.
func (m *Model) handleGroupMsg(msg tea.Msg) tea.Cmd {
	switch msg := msg.(type) {
	case topicsMsg:
		// Another list, asked for by an earlier form, would move the choice.
		if !m.topics.loaded || m.topics.err != nil {
			m.topics.names, m.topics.err, m.topics.loaded = msg.names, msg.err, true
		}
	case groupsMsg:
		if m.groups != nil {
			m.groups.refresh(msg)
		}
	case groupOpenMsg:
		return m.handleGroupOpen(msg)
	case groupRecordMsg:
		return m.handleGroupRecord(msg)
	case *groupWriteMsg:
		m.status = msg.outcome()
		// The records are still held; one that came again meanwhile stays once.
		if msg.err != nil && msg.read != nil && !msg.read.ended {
			msg.read.hold(msg.records...)
		}

		return m.fetchGroups()
	}

	return nil
}

func (m *Model) handleGroupOpen(msg groupOpenMsg) tea.Cmd {
	if msg.read != m.reading {
		return nil
	}
	if msg.err != nil {
		m.endGroup(msg.err)

		return nil
	}

	msg.read.tail = msg.tail
	m.status = status{text: "reading " + groupName(msg.read.name), level: statusOK}

	return m.nextRecord(msg.read)
}

func (m *Model) handleGroupRecord(msg groupRecordMsg) tea.Cmd {
	if msg.read != m.reading {
		return nil
	}
	if msg.ended {
		m.endGroup(msg.err)

		return nil
	}

	msg.read.received++
	msg.read.hold(msg.record)

	return m.nextRecord(msg.read)
}

// endGroup shows why the server ended the read, after which this member holds
// nothing.
func (m *Model) endGroup(err error) {
	m.reading.ended, m.reading.err, m.reading.held = true, err, nil
	m.reading.stop()
	m.status = status{text: groupName(m.reading.name) + ": read ended", level: statusFail}
	if err != nil {
		m.status.text += ": " + reason(err)
	}
}

// handleGroupsKey handles a key of the open group screen; ok is false for one
// that is not its own.
func (m *Model) handleGroupsKey(key string) (cmd tea.Cmd, ok bool) {
	if m.zone == zoneStream {
		switch key {
		case keyUp, "k":
			m.moveInGroups(-1)

			return nil, true
		case keyDown, "j":
			m.moveInGroups(1)

			return nil, true
		}
	}

	if m.reading != nil {
		return m.handleReadKey(key)
	}

	switch key {
	case keyEscape:
		m.closeGroups()
		m.status = status{text: helpLive, level: statusIdle}

		return nil, true
	case keyNewGroup:
		m.openGroupForm(cmdNewGroup, "", nil)

		return nil, true
	}

	kind, ok := map[string]commandKind{
		keyEnter: cmdReadGroup, keyMoveGroup: cmdMoveGroup, keyDeleteGroup: cmdDeleteGroup,
	}[key]
	if !ok || key == keyEnter && m.zone != zoneStream {
		return nil, false
	}
	if len(m.groups.infos) > 0 {
		m.openGroupForm(kind, m.groups.infos[m.groups.selected].Name, nil)
	}

	return nil, true
}

func (m *Model) handleReadKey(key string) (cmd tea.Cmd, ok bool) {
	read := m.reading
	switch key {
	case keyEscape:
		m.leaveGroup()
		m.status = status{text: "left " + groupName(read.name), level: statusIdle}

		return m.fetchGroups(), true
	case keyAck, keyAckAll, keyNack:
	default:
		return nil, false
	}

	if len(read.held) == 0 {
		return nil, true
	}
	selected := []stratusv1.OutputRecord{read.held[read.selected]}
	switch key {
	case keyAckAll:
		return m.ack(slices.Clone(read.held)), true
	case keyNack:
		m.openGroupForm(cmdNack, read.name, selected)

		return nil, true
	default:
		return m.ack(selected), true
	}
}

func (m *Model) openGroupForm(kind commandKind, group string, records []stratusv1.OutputRecord) {
	m.form = newForm(kind, &m.styles, m.formWidth())
	m.form.group, m.form.records = group, records
	if group != "" {
		m.form.title = withTopic(m.form.title, group)
	}
	if len(records) > 0 {
		m.form.title += " ▏ " + describe(recordIDs(records))
	}
	m.status = status{text: awaitingInput, level: statusIdle}
	if group != "" {
		// The title cuts a long name.
		m.status.text += " for " + groupName(group)
	}
}

func (m *Model) moveInGroups(step int) {
	if m.reading != nil {
		m.reading.selected = moved(m.reading.selected, step, len(m.reading.held))

		return
	}

	if count := len(m.groups.infos); count > 0 {
		m.groups.choose(moved(m.groups.selected, step, count))
	}
}

func (m *Model) wheelGroups(msg tea.MouseWheelMsg) {
	switch msg.Button {
	case tea.MouseWheelUp:
		m.moveInGroups(-1)
	case tea.MouseWheelDown:
		m.moveInGroups(1)
	}
}

// groupKeys is the help bar of the open group screen.
func (m *Model) groupKeys() [][2]string {
	if m.reading != nil {
		return [][2]string{
			{helpArrows, helpSelect},
			{keyAck, "ack"},
			{keyAckAll, "ack all"},
			{keyNack, "nack"},
			{keyEscape, "leave group"},
			{keyTab, helpFocus},
			{keyQuit, helpQuit},
		}
	}

	enter := "read"
	if m.zone == zoneMenu {
		enter = helpRun
	}

	return [][2]string{
		{helpArrows, helpSelect},
		{keyEnter, enter},
		{keyNewGroup, "new"},
		{keyMoveGroup, "move"},
		{keyDeleteGroup, "delete group"},
		{keyEscape, helpLive},
		{keyTab, helpFocus},
		{keyQuit, helpQuit},
	}
}

// refresh replaces the groups and keeps the same one selected.
func (l *groupList) refresh(msg groupsMsg) {
	l.infos, l.err, l.loaded = msg.infos, msg.err, true
	at := slices.IndexFunc(l.infos, func(info stratusv1.GroupInfo) bool { return info.Name == l.name })
	if at < 0 {
		at = max(0, min(l.selected, len(l.infos)-1))
	}
	l.choose(at)
}

func (l *groupList) choose(at int) {
	l.selected = at
	if at < len(l.infos) {
		l.name = l.infos[at].Name
	}
}

func (l *groupList) title(topic string) string {
	return fmt.Sprintf("%s ▏ %d", withTopic(labelGroups, topic), len(l.infos))
}

func (l *groupList) rows(s *styles) []string {
	switch {
	case l.err != nil:
		return []string{s.err.Render("groups unavailable: " + sanitize([]byte(reason(l.err))))}
	case !l.loaded:
		return []string{s.dim.Render("loading…")}
	case len(l.infos) == 0:
		return []string{s.dim.Render("no groups, [" + keyNewGroup + "] starts one")}
	}

	nameWidth := 0
	for i := range l.infos {
		nameWidth = max(nameWidth, lipgloss.Width(sanitize([]byte(l.infos[i].Name))))
	}
	nameWidth = min(nameWidth, maxTopicCells)

	rows := make([]string, 0, len(l.infos))
	for i := range l.infos {
		info := &l.infos[i]
		// A longer name is shown whole: two may differ only at their ends.
		name := sanitize([]byte(info.Name))
		rows = append(rows, s.value.Render(fit(name, max(nameWidth, lipgloss.Width(name))))+
			s.label.Render(fmt.Sprintf(" at #%d ▏ lag %s ▏ held %d ▏ members %d", info.Position, humanCount(info.Lag), info.Held, info.Members))+
			s.dim.Render(rareCounts(info)))
	}

	return rows
}

// rareCounts names the counts that are zero in most groups, without those that
// are.
func rareCounts(info *stratusv1.GroupInfo) string {
	var text string
	for _, count := range []struct {
		label string
		value uint64
	}{{"delayed", info.Delayed}, {"ahead", info.AckedAhead}, {"removed", info.RemovedRecords}} {
		if count.value > 0 {
			text += " ▏ " + count.label + " " + humanCount(count.value)
		}
	}

	return text
}

// hold adds the records it does not have yet.
func (r *groupRead) hold(records ...stratusv1.OutputRecord) {
	for _, record := range records {
		if !slices.ContainsFunc(r.held, func(h stratusv1.OutputRecord) bool { return h.ID == record.ID }) {
			r.held = append(r.held, record)
		}
	}
}

func (r *groupRead) drop(ids []uint64) {
	r.held = slices.DeleteFunc(r.held, func(h stratusv1.OutputRecord) bool { return slices.Contains(ids, h.ID) })
	r.selected = max(0, min(r.selected, len(r.held)-1))
}

func (r *groupRead) title(topic string) string {
	state := "READING"
	if r.ended {
		state = "ENDED"
	}

	return fmt.Sprintf("%s ▏ %s ▏ held %d ▏ rx %s", withTopic(withTopic("GROUP", topic), r.name), state, len(r.held), humanCount(r.received))
}

func (r *groupRead) rows(s *styles) []string {
	if r.ended {
		text := "the read ended"
		if r.err != nil {
			text += ": " + sanitize([]byte(reason(r.err)))
		}

		return []string{s.err.Render(text)}
	}
	if len(r.held) == 0 {
		return []string{s.dim.Render("waiting for records…")}
	}

	rows := make([]string, 0, len(r.held))
	for _, record := range r.held {
		rows = append(rows, s.recordID.Render(fmt.Sprintf("#%08d ", record.ID))+s.recordData.Render(sanitize(record.RawData)))
	}

	return rows
}

// groupName names a group in a message.
func groupName(name string) string {
	return "group " + sanitize([]byte(name))
}

func recordIDs(records []stratusv1.OutputRecord) []uint64 {
	ids := make([]uint64, 0, len(records))
	for _, record := range records {
		ids = append(ids, record.ID)
	}

	return ids
}

// describe names one record by its ID and more by their number.
func describe(ids []uint64) string {
	if len(ids) == 1 {
		return fmt.Sprintf("#%d", ids[0])
	}

	return fmt.Sprintf("%d records", len(ids))
}

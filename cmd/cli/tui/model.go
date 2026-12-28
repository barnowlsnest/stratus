package tui

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const (
	// maxViewerLines is the depth of the scrollback kept by the viewer.
	maxViewerLines = 5000
	// sideWidth is the outer width of the right hand column.
	sideWidth = 38
	// infoHeight is the outer height of the info panel.
	infoHeight = 12
	// minPanelWidth and minPanelHeight keep the panels renderable on small
	// terminals, even when the frame then overflows the window.
	minPanelWidth  = 24
	minPanelHeight = 5
)

// Key names routed by the console.
const (
	keyQuit      = "q"
	keyInterrupt = "ctrl+c"
	keyEscape    = "esc"
	keyTab       = "tab"
	keyShiftTab  = "shift+tab"
	keyUp        = "up"
	keyDown      = "down"
	keyEnter     = "enter"
	keyEnd       = "end"
	keyBottom    = "G"
	keyFollow    = "f"
	keyClear     = "c"
	keyFind      = "/"
	keyNextPage  = "n"
	keyTopic     = "t"
	keyGroups    = "g"
)

type zone int

const (
	zoneStream zone = iota
	zoneMenu
)

type statusLevel int

const (
	statusIdle statusLevel = iota
	statusOK
	statusBusy
	statusFail
)

type status struct {
	text  string
	level statusLevel
}

// results is a search by write time, shown in place of the live stream.
type results struct {
	start, end time.Time
	// token asks for the next page; empty before the first and after the last.
	token string
	// loading is set while a page is on its way, and failed when the last one
	// ended with an error.
	loading bool
	failed  bool
	count   int
	lines   []string
	viewer  viewport.Model
}

// Model is the root Bubble Tea model of the stratus TUI: a live stream viewer
// on the left, live stream info and the command menu on the right.
type Model struct {
	// ctx yields the context every write is issued under, resolved at call time
	// rather than stored on the model. Reads use the session's, which ends when
	// the topic is switched.
	ctx    func() context.Context
	client *stratusv1.Client
	opts   *options.Options
	styles styles

	width  int
	height int
	ready  bool

	session *session

	viewer viewport.Model
	lines  []string
	follow bool

	// found is the open search, nil while the live stream is shown.
	found *results

	// groups is the open list of consumer groups, and reading the group read on
	// top of it. Both are nil while the live stream is shown.
	groups  *groupList
	reading *groupRead
	// topics is what the topic form offers to choose from.
	topics topicList

	info      stratusv1.StreamInfo
	online    bool
	updatedAt time.Time
	received  uint64
	window    uint64
	flux      float64

	menu   []menuItem
	sel    int
	zone   zone
	form   *form
	status status

	tail <-chan tailEvent
	// loaded is set once the topic's history was asked for, after which its live
	// tail runs, and missing while the server does not know the topic.
	loaded  bool
	missing bool
	pulse   int
}

func NewModel(ctx context.Context, client *stratusv1.Client, opts *options.Options) *Model {
	m := &Model{
		ctx:    func() context.Context { return ctx },
		client: client,
		opts:   opts,
		styles: newStyles(),
		viewer: viewport.New(),
		follow: true,
		menu:   newMenu(),
	}
	m.openSession("")
	m.status = status{text: "linking to " + m.addr(), level: statusBusy}

	return m
}

// openSession starts a session on topic.
func (m *Model) openSession(topic string) {
	ctx, stop := context.WithCancel(m.ctx())
	m.session = &session{topic: topic, ctx: func() context.Context { return ctx }, stop: stop}
}

// send ties the answer of cmd to the current session.
func (m *Model) send(cmd tea.Cmd) tea.Cmd {
	current := m.session

	return func() tea.Msg { return sessionMsg{session: current, msg: cmd()} }
}

func (m *Model) fetchInfo() tea.Cmd {
	return m.send(fetchInfoCmd(m.session.ctx(), m.client, m.session.topic))
}

// switchTopic ends the session, with its live tail, and starts one on topic
// with an empty view. Writes on their way are not stopped.
func (m *Model) switchTopic(topic string) tea.Cmd {
	m.session.stop()
	m.openSession(topic)

	m.lines, m.found, m.tail = nil, nil, nil
	m.closeGroups()
	m.viewer.SetContentLines(nil)
	m.refollow()
	m.info, m.updatedAt = stratusv1.StreamInfo{}, time.Time{}
	m.received, m.window, m.flux = 0, 0, 0
	m.loaded, m.missing = false, false
	m.zone = zoneStream
	m.status = status{text: "switching to " + topicName(topic) + "…", level: statusBusy}

	return m.fetchInfo()
}

// handleSession passes on a message of the current session. One of an ended
// session is dropped, but for the result of a write, which goes to the status
// bar with its topic.
func (m *Model) handleSession(msg sessionMsg) tea.Cmd {
	if msg.session == m.session {
		_, cmd := m.Update(msg.msg)

		return cmd
	}

	if result, ok := msg.msg.(writeResult); ok {
		m.status = result.outcome()
		m.status.text = topicName(msg.session.topic) + ": " + m.status.text
	}

	return nil
}

// addr is the stratus endpoint the console is attached to.
func (m *Model) addr() string {
	return net.JoinHostPort(m.opts.Host, strconv.Itoa(m.opts.Port))
}

func (m *Model) Init() tea.Cmd {
	return tea.Batch(
		m.fetchInfo(),
		tickCmd(),
	)
}

func (m *Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.resize(msg.Width, msg.Height)
		return m, nil

	case tea.KeyPressMsg:
		cmd := m.handleKey(msg)

		return m, cmd

	case tea.MouseWheelMsg:
		cmd := m.handleWheel(msg)

		return m, cmd

	case tickMsg:
		m.flux = float64(m.window) / infoInterval.Seconds()
		m.window = 0
		m.pulse++

		return m, tea.Batch(m.fetchInfo(), m.fetchGroups(), tickCmd())

	case sessionMsg:
		cmd := m.handleSession(msg)

		return m, cmd

	case infoMsg:
		cmd := m.handleInfo(msg)

		return m, cmd

	case seedMsg:
		cmd := m.handleSeed(msg)

		return m, cmd

	case tailMsg:
		cmd := m.handleTail(msg)

		return m, cmd

	case tailDoneMsg:
		m.append(eventLine(&m.styles, &m.styles.warn, time.Now(), "live tail stopped"))

		return m, nil

	case addMsg:
		cmd := m.handleAdd(msg)

		return m, cmd

	case deleteMsg:
		cmd := m.handleDelete(msg)

		return m, cmd

	case reconcileMsg:
		cmd := m.handleReconcile(msg)

		return m, cmd

	case findMsg:
		m.handleFind(msg)

		return m, nil
	}

	cmd := m.handleGroupMsg(msg)

	return m, cmd
}

func (m *Model) handleWheel(msg tea.MouseWheelMsg) tea.Cmd {
	if m.found != nil {
		return m.found.scroll(msg)
	}
	if m.groups != nil {
		m.wheelGroups(msg)

		return nil
	}

	if msg.Button == tea.MouseWheelUp {
		m.follow = false
	}

	viewer, cmd := m.viewer.Update(msg)
	m.viewer = viewer

	return cmd
}

func (m *Model) handleAdd(msg addMsg) tea.Cmd {
	m.status = msg.outcome()
	if msg.err != nil {
		return nil
	}

	return m.fetchInfo()
}

func (m *Model) handleDelete(msg deleteMsg) tea.Cmd {
	m.status = msg.outcome()
	if msg.err != nil {
		return nil
	}

	// The deleted records are gone from the stream, so snap back to the live end
	// and keep showing what the stream actually holds.
	m.append(eventLine(&m.styles, &m.styles.warn, time.Now(),
		fmt.Sprintf("deleted #%d → #%d ▏ stream now #%d → #%d",
			msg.res.DeletedRecords.Start, msg.res.DeletedRecords.End,
			msg.res.StreamRecords.Start, msg.res.StreamRecords.End)))
	m.refollow()

	return m.fetchInfo()
}

func (m *Model) handleReconcile(msg reconcileMsg) tea.Cmd {
	m.status = msg.outcome()
	if msg.err != nil {
		return nil
	}

	return m.fetchInfo()
}

// find opens a search in place of the live stream, which keeps filling behind
// it, and loads its first page.
func (m *Model) find(start, end time.Time) tea.Cmd {
	m.found = &results{start: start, end: end, loading: true, viewer: viewport.New()}
	m.resizeViewer(&m.found.viewer)
	m.closeGroups()
	m.zone = zoneStream
	m.status = status{text: "searching…", level: statusBusy}

	return findCmd(m.session.ctx(), m.client, m.session.topic, m.found)
}

// nextPage loads the next page of the open search, unless one is on its way or
// there is none.
func (m *Model) nextPage() tea.Cmd {
	if m.found.loading || m.found.token == "" {
		return nil
	}

	m.found.loading = true
	m.status = status{text: "loading next page…", level: statusBusy}

	return findCmd(m.session.ctx(), m.client, m.session.topic, m.found)
}

// handleFind adds a page to the search it belongs to, and drops it when that
// search was closed or replaced meanwhile.
func (m *Model) handleFind(msg findMsg) {
	if msg.found != m.found {
		return
	}

	m.found.loading = false
	m.found.failed = msg.err != nil
	if msg.err != nil {
		m.status = status{text: "find failed: " + reason(msg.err), level: statusFail}

		return
	}

	m.found.token = msg.page.NextToken
	m.found.add(&m.styles, msg.page.Records)
	m.status = status{text: fmt.Sprintf("found %d records", m.found.count), level: statusOK}
	if m.found.count == 0 {
		m.status.text = "no records found"
	}
}

// add appends records below those shown, without moving the view, and drops
// the oldest rows past maxViewerLines.
func (r *results) add(s *styles, records []stratusv1.TimedRecord) {
	for _, record := range records {
		r.lines = append(r.lines, foundLine(s, record))
	}
	r.count += len(records)

	offset := r.viewer.YOffset()
	if dropped := len(r.lines) - maxViewerLines; dropped > 0 {
		r.lines = r.lines[dropped:]
		offset -= dropped
	}

	r.viewer.SetContentLines(r.lines)
	r.viewer.SetYOffset(offset)
}

func (r *results) scroll(msg tea.Msg) tea.Cmd {
	viewer, cmd := r.viewer.Update(msg)
	r.viewer = viewer

	return cmd
}

func (m *Model) handleInfo(msg infoMsg) tea.Cmd {
	if grpcstatus.Code(msg.err) == codes.NotFound {
		m.handleMissing()

		return nil
	}

	if msg.err != nil {
		if m.online {
			m.append(eventLine(&m.styles, &m.styles.err, time.Now(), "link lost: "+reason(msg.err)))
		}

		m.online = false

		return nil
	}

	m.online = true
	m.missing = false
	m.info = msg.info
	m.updatedAt = time.Now()

	if m.loaded {
		return nil
	}

	m.loaded = true
	// The append that created the topic keeps its result in the status bar.
	if m.status.level != statusOK {
		m.status = status{text: "linked to " + m.addr(), level: statusOK}
		if m.session.topic != "" {
			m.status.text = "showing " + topicName(m.session.topic)
		}
	}

	return m.send(seedCmd(m.session.ctx(), m.client, m.session.topic, msg.info.Range))
}

// handleMissing shows that the server is there but does not know the topic. The
// info refresh goes on, so the topic is loaded once an append creates it.
func (m *Model) handleMissing() {
	m.online = true
	m.info = stratusv1.StreamInfo{}
	m.updatedAt = time.Now()

	if !m.missing {
		m.missing = true
		m.status = status{text: topicName(m.session.topic) + " does not exist, " + labelAppend + " creates it", level: statusIdle}
	}
}

func (m *Model) handleSeed(msg seedMsg) tea.Cmd {
	if msg.err != nil {
		m.append(eventLine(&m.styles, &m.styles.warn, time.Now(), "history unavailable: "+reason(msg.err)))
	}

	now := time.Now()
	for _, record := range msg.records {
		m.append(recordLine(&m.styles, record, now))
	}

	m.append(eventLine(&m.styles, &m.styles.ok, now, fmt.Sprintf("live tail from #%d", msg.nextID)))

	m.tail = startTail(m.session.ctx(), m.client, m.session.topic, msg.nextID)

	return m.send(waitTailCmd(m.tail))
}

func (m *Model) handleTail(msg tailMsg) tea.Cmd {
	if msg.event.err != nil {
		m.append(eventLine(&m.styles, &m.styles.err, time.Now(), "tail: "+reason(msg.event.err)))

		return m.send(waitTailCmd(m.tail))
	}

	m.received++
	m.window++
	m.append(recordLine(&m.styles, msg.event.record, time.Now()))

	return m.send(waitTailCmd(m.tail))
}

func (m *Model) handleKey(msg tea.KeyPressMsg) tea.Cmd {
	key := msg.String()

	if m.form != nil {
		return m.handleFormKey(msg, key)
	}

	if cmd, ok := m.handleScreenKey(key); ok {
		return cmd
	}

	for _, item := range m.menu {
		if item.key == key {
			return m.launch(item.kind)
		}
	}

	switch key {
	case keyInterrupt, keyQuit, keyEscape:
		return tea.Quit
	case keyTab, keyShiftTab:
		m.zone = 1 - m.zone
		return nil
	case keyFollow:
		m.follow = !m.follow
		if m.follow {
			m.viewer.GotoBottom()
		}

		return nil
	case keyClear:
		m.lines = nil
		m.viewer.SetContentLines(nil)

		return nil
	}

	if m.zone == zoneMenu {
		return m.handleMenuKey(key)
	}

	if m.found != nil {
		if key == keyEnd || key == keyBottom {
			m.found.viewer.GotoBottom()

			return nil
		}

		return m.found.scroll(msg)
	}

	// The keys left would scroll the live stream behind the groups.
	if m.groups != nil {
		return nil
	}

	if key == keyEnd || key == keyBottom {
		m.refollow()

		return nil
	}

	m.follow = false

	viewer, cmd := m.viewer.Update(msg)
	m.viewer = viewer

	return cmd
}

// handleScreenKey handles a key of the search or group screen shown in place of
// the live stream; ok is false for one that is not its own.
func (m *Model) handleScreenKey(key string) (cmd tea.Cmd, ok bool) {
	if m.groups != nil {
		return m.handleGroupsKey(key)
	}

	if m.found != nil {
		switch key {
		case keyEscape:
			m.found = nil
			m.status = status{text: helpLive, level: statusIdle}

			return nil, true
		case keyNextPage:
			return m.nextPage(), true
		}
	}

	return nil, false
}

func (m *Model) handleMenuKey(key string) tea.Cmd {
	switch key {
	case keyUp, "k":
		m.sel = (m.sel - 1 + len(m.menu)) % len(m.menu)
	case keyDown, "j":
		m.sel = (m.sel + 1) % len(m.menu)
	case keyEnter:
		return m.launch(m.menu[m.sel].kind)
	}

	return nil
}

func (m *Model) handleFormKey(msg tea.KeyPressMsg, key string) tea.Cmd {
	if m.form.kind == cmdTopic && m.chooseTopic(key) {
		return nil
	}

	switch key {
	case keyEscape, keyInterrupt:
		m.form = nil
		m.status = status{text: "aborted", level: statusIdle}

		return nil
	case keyTab, keyDown:
		m.form.next()
		return nil
	case keyShiftTab, keyUp:
		m.form.prev()
		return nil
	case keyEnter:
		return m.submit()
	}

	cmd := m.form.update(msg)
	m.topics.typed(m.form)

	return cmd
}

// launch runs a command outright, or opens the form collecting its arguments.
func (m *Model) launch(kind commandKind) tea.Cmd {
	m.zone = zoneMenu

	for i, item := range m.menu {
		if item.kind == kind {
			m.sel = i
		}
	}

	if kind == cmdReconcile {
		m.status = status{text: "reconciling cache…", level: statusBusy}

		return m.send(reconcileCmd(m.ctx(), m.client, m.session.topic))
	}

	if kind == cmdGroups {
		return m.openGroups()
	}

	m.form = newForm(kind, &m.styles, m.formWidth())
	m.status = status{text: awaitingInput, level: statusIdle}
	if kind == cmdTopic {
		m.topics = topicList{selected: -1}

		return listTopicsCmd(m.ctx(), m.client)
	}
	m.form.title = withTopic(m.form.title, m.session.topic)

	return nil
}

func (m *Model) submit() tea.Cmd {
	if name, ok := m.topics.chosen(); ok && m.form.kind == cmdTopic {
		m.form = nil

		return m.switchTopic(name)
	}

	values, err := m.form.values()
	if err != nil {
		m.status = status{text: err.Error(), level: statusFail}

		return nil
	}

	sent := m.form
	m.form = nil

	switch sent.kind {
	case cmdAppend:
		key, _ := strconv.ParseUint(values[0], 10, 64)
		m.status = status{text: "appending…", level: statusBusy}

		return m.send(addCmd(m.ctx(), m.client, m.session.topic, key, values[1]))
	case cmdDelete:
		endID, _ := strconv.ParseUint(values[0], 10, 64)
		m.status = status{text: "deleting…", level: statusBusy}

		return m.send(deleteCmd(m.ctx(), m.client, m.session.topic, endID))
	case cmdFind:
		// The form checked both; an empty end stays a zero time.
		now := time.Now()
		start, _, _ := options.ParseTime(values[0], now)
		end, _, _ := options.ParseTime(values[1], now)

		return m.find(start, end)
	case cmdTopic:
		return m.switchTopic(values[0])
	default:
		return m.submitGroup(sent, values)
	}
}

// append adds a rendered row to the scrollback, trimming the oldest rows.
func (m *Model) append(line string) {
	m.lines = append(m.lines, line)
	if len(m.lines) > maxViewerLines {
		m.lines = m.lines[len(m.lines)-maxViewerLines:]
	}

	m.viewer.SetContentLines(m.lines)

	if m.follow {
		m.viewer.GotoBottom()
	}
}

// refollow resumes live follow and jumps to the newest row.
func (m *Model) refollow() {
	m.follow = true
	m.viewer.GotoBottom()
}

func (m *Model) resize(width, height int) {
	m.width, m.height, m.ready = width, height, true

	m.resizeViewer(&m.viewer)
	m.viewer.SetContentLines(m.lines)
	if m.found != nil {
		m.resizeViewer(&m.found.viewer)
	}

	if m.form != nil {
		for i := range m.form.fields {
			m.form.fields[i].input.SetWidth(m.formWidth())
		}
	}

	if m.follow {
		m.viewer.GotoBottom()
	}
}

// resizeViewer fits a viewer into the left panel.
func (m *Model) resizeViewer(viewer *viewport.Model) {
	viewer.SetWidth(m.streamWidthOuter() - 2)
	viewer.SetHeight(max(1, m.bodyHeight()-3))
}

// bodyHeight is the height left for the panels once the header, the status bar
// and the help bar are taken out.
func (m *Model) bodyHeight() int {
	return max(minPanelHeight, m.height-3)
}

// sideWidthOuter is the outer width of the right hand column, borders included.
func (m *Model) sideWidthOuter() int {
	if m.width < sideWidth+minPanelWidth {
		return max(minPanelWidth, m.width/2)
	}

	return sideWidth
}

// streamWidthOuter is the outer width of the stream viewer panel.
func (m *Model) streamWidthOuter() int {
	return max(minPanelWidth, m.width-m.sideWidthOuter())
}

// infoHeightOuter is the outer height of the info panel; the command panel
// takes whatever is left of the column.
func (m *Model) infoHeightOuter() int {
	return min(infoHeight, max(minPanelHeight, m.bodyHeight()-minPanelHeight))
}

func (m *Model) formWidth() int {
	return max(8, m.sideWidthOuter()-6)
}

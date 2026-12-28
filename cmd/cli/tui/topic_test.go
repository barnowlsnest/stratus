package tui

import (
	"context"
	"strings"
	"sync"
	"time"

	"charm.land/lipgloss/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	tea "charm.land/bubbletea/v2"

	stratusv1api "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const ordersTopic = "orders"

// topicServer keeps the payloads of each topic in memory and notes the calls it
// got as "method topic".
type topicServer struct {
	stratusv1api.UnimplementedStreamServiceServer
	mu     sync.Mutex
	topics map[string][]string
	calls  []string
	// failWrites makes AckGroup and NackGroup fail.
	failWrites bool
	// ended gets the topic of each ReadOffset its client canceled.
	ended chan string
}

func newTopicServer(topics map[string][]string) *topicServer {
	return &topicServer{topics: topics, ended: make(chan string, 16)}
}

// get notes the call and returns the topic's payloads.
func (f *topicServer) get(method, topic string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, method+" "+topic)
	payloads, ok := f.topics[topic]
	if !ok {
		return nil, grpcstatus.Error(codes.NotFound, "topic not found")
	}

	return payloads, nil
}

// takeCalls returns the calls noted since the last takeCalls.
func (f *topicServer) takeCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	calls := f.calls
	f.calls = nil

	return calls
}

func (f *topicServer) GetStreamInfo(
	_ context.Context, req *stratusv1api.GetStreamInfoRequest,
) (*stratusv1api.GetStreamInfoResponse, error) {
	payloads, err := f.get("info", req.GetTopic())
	if err != nil {
		return nil, err
	}

	return &stratusv1api.GetStreamInfoResponse{Info: &stratusv1api.StreamInfo{
		Range: &stratusv1api.Range{Start: 1, End: uint64(len(payloads))},
	}}, nil
}

func (f *topicServer) Add(_ context.Context, req *stratusv1api.AddRequest) (*stratusv1api.AddResponse, error) {
	_, _ = f.get("add", req.GetTopic())

	f.mu.Lock()
	defer f.mu.Unlock()
	f.topics[req.GetTopic()] = append(f.topics[req.GetTopic()], string(req.GetRecords()[0].GetRawData()))

	return &stratusv1api.AddResponse{AddedRecords: &stratusv1api.Range{Start: 1, End: 1}}, nil
}

func (f *topicServer) Delete(_ context.Context, req *stratusv1api.DeleteRequest) (*stratusv1api.DeleteResponse, error) {
	_, err := f.get("delete", req.GetTopic())

	return &stratusv1api.DeleteResponse{}, err
}

func (f *topicServer) ReconcileCache(
	_ context.Context, req *stratusv1api.ReconcileCacheRequest,
) (*stratusv1api.ReconcileCacheResponse, error) {
	_, err := f.get("reconcile", req.GetTopic())

	return &stratusv1api.ReconcileCacheResponse{}, err
}

func (f *topicServer) FindByTime(
	_ context.Context, req *stratusv1api.FindByTimeRequest,
) (*stratusv1api.FindByTimeResponse, error) {
	_, err := f.get("find", req.GetTopic())

	return &stratusv1api.FindByTimeResponse{}, err
}

func (f *topicServer) ReadOffset(
	req *stratusv1api.ReadOffsetRequest, str grpc.ServerStreamingServer[stratusv1api.ReadResponse],
) error {
	payloads, err := f.get("read", req.GetTopic())
	if err != nil {
		return err
	}

	// As the real server, it sends one record fewer than max_records.
	left := req.GetMaxRecords() - 1
	for id := req.GetStartId(); id <= uint64(len(payloads)) && left > 0; id++ {
		record := &stratusv1api.OutputRecord{Id: id, RawData: []byte(payloads[id-1])}
		if err := str.Send(&stratusv1api.ReadResponse{Records: []*stratusv1api.OutputRecord{record}}); err != nil {
			return err
		}
		left--
	}
	if left == 0 {
		return nil
	}

	<-str.Context().Done()
	f.ended <- req.GetTopic()

	return str.Context().Err()
}

// ReadGroup sends the record 1 and holds the read open.
func (f *topicServer) ReadGroup(
	req *stratusv1api.ReadGroupRequest, str grpc.ServerStreamingServer[stratusv1api.ReadResponse],
) error {
	if _, err := f.get("group read", req.GetTopic()); err != nil {
		return err
	}
	if err := str.Send(&stratusv1api.ReadResponse{Records: []*stratusv1api.OutputRecord{{Id: 1}}}); err != nil {
		return err
	}
	<-str.Context().Done()

	return str.Context().Err()
}

// groupWrite notes the call and fails it when failWrites is set.
func (f *topicServer) groupWrite(method, topic string) error {
	_, err := f.get(method, topic)
	if f.failWrites {
		return grpcstatus.Error(codes.Internal, "disk")
	}

	return err
}

func (f *topicServer) AckGroup(_ context.Context, req *stratusv1api.AckGroupRequest) (*stratusv1api.AckGroupResponse, error) {
	return &stratusv1api.AckGroupResponse{}, f.groupWrite("group ack", req.GetTopic())
}

func (f *topicServer) NackGroup(_ context.Context, req *stratusv1api.NackGroupRequest) (*stratusv1api.NackGroupResponse, error) {
	return &stratusv1api.NackGroupResponse{}, f.groupWrite("group nack", req.GetTopic())
}

func (f *topicServer) ListGroups(_ context.Context, req *stratusv1api.ListGroupsRequest) (*stratusv1api.ListGroupsResponse, error) {
	_, err := f.get("group list", req.GetTopic())

	return &stratusv1api.ListGroupsResponse{Groups: []*stratusv1api.GroupInfo{{Name: workers}}}, err
}

func (f *topicServer) SetGroupPosition(
	_ context.Context, req *stratusv1api.SetGroupPositionRequest,
) (*stratusv1api.SetGroupPositionResponse, error) {
	return &stratusv1api.SetGroupPositionResponse{}, f.groupWrite("group set", req.GetTopic())
}

func (f *topicServer) DeleteGroup(
	_ context.Context, req *stratusv1api.DeleteGroupRequest,
) (*stratusv1api.DeleteGroupResponse, error) {
	return &stratusv1api.DeleteGroupResponse{}, f.groupWrite("group delete", req.GetTopic())
}

// step runs cmd, hands its message to m, and returns the command that follows.
func step(m *Model, cmd tea.Cmd) tea.Cmd {
	_, next := m.Update(cmd())

	return next
}

// reads counts the ReadOffset calls for topic since the last takeCalls.
func (f *topicServer) reads(topic string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	count := 0
	for _, call := range f.calls {
		if call == "read "+topic {
			count++
		}
	}

	return count
}

// load runs a topic's info and history reads and waits until the server has its
// live tail.
func (s *SeedSuite) load(m *Model, svc *topicServer, cmd tea.Cmd) {
	s.T().Helper()

	before := svc.reads(m.session.topic)
	seed := step(m, cmd)
	s.Require().NotNil(seed)
	s.Require().NotNil(step(m, seed))
	s.Require().Eventually(func() bool { return svc.reads(m.session.topic) == before+2 }, callTimeout, time.Millisecond)
}

// topicModel is a model over svc that shows the default stream.
func (s *SeedSuite) topicModel(svc *topicServer) *Model {
	s.T().Helper()

	ctx, cancel := context.WithCancel(context.Background())
	m := NewModel(ctx, s.serve(svc), &options.Options{Host: "127.0.0.1", Port: 8000})
	s.T().Cleanup(cancel)
	m.Update(tea.WindowSizeMsg{Width: 120, Height: 32})
	s.load(m, svc, m.fetchInfo())

	return m
}

// submitForm opens the form of key, fills in values and submits it.
func submitForm(m *Model, key string, values ...string) tea.Cmd {
	press(m, key)
	for i, value := range values {
		m.form.fields[i].input.SetValue(value)
	}

	return press(m, keyEnter)
}

// Switching shows the topic's records alone and stops the old topic's live
// tail; an empty name goes back to the default stream.
func (s *SeedSuite) TestSwitchTopic() {
	svc := newTopicServer(map[string][]string{"": {"plain-1"}, ordersTopic: {"order-1", "order-2"}})
	m := s.topicModel(svc)
	s.Contains(m.View().Content, "plain-1")
	m.received = 7
	m.follow = false
	s.NotNil(submitForm(m, keyFind, "1h"))

	switches := []struct {
		topic    string
		old      string
		expected []string
		absent   []string
		status   string
	}{
		{topic: ordersTopic, expected: []string{"STREAM ▏ orders ▏ LIVE ▏ rx 0", "order-1", "order-2"},
			absent: []string{"plain-1", "FIND ▏"}, status: "showing topic orders"},
		{topic: "", old: ordersTopic, expected: []string{"STREAM ▏ LIVE", "plain-1"},
			absent: []string{"order-1", "orders"}, status: "linked to 127.0.0.1:8000"},
	}
	for _, tc := range switches {
		s.load(m, svc, submitForm(m, keyTopic, tc.topic))

		select {
		case actual := <-svc.ended:
			s.Equal(tc.old, actual)
		case <-time.After(callTimeout):
			s.Fail("the old tail still runs")
		}
		actual := m.View().Content
		for _, expected := range tc.expected {
			s.Contains(actual, expected)
		}
		for _, absent := range tc.absent {
			s.NotContains(actual, absent)
		}
		s.Equal(status{text: tc.status, level: statusOK}, m.status)
	}
}

// Every read and write goes to the topic shown.
func (s *SeedSuite) TestCallsUseTopic() {
	for _, topic := range []string{"", ordersTopic} {
		s.Run(topicName(topic), func() {
			svc := newTopicServer(map[string][]string{"": {"a"}, ordersTopic: {"b"}})
			m := s.topicModel(svc)
			if topic != "" {
				s.load(m, svc, submitForm(m, keyTopic, topic))
			}
			calls := svc.takeCalls()
			s.Equal([]string{"info " + topic, "read " + topic, "read " + topic}, calls[len(calls)-3:])

			for _, tc := range []struct {
				cmd      tea.Cmd
				expected string
			}{
				{cmd: submitForm(m, "a", "9", "payload"), expected: "add"},
				{cmd: submitForm(m, "d", "1"), expected: "delete"},
				{cmd: press(m, "r"), expected: "reconcile"},
				{cmd: submitForm(m, keyFind, "1h"), expected: "find"},
			} {
				step(m, tc.cmd)
				s.Equal(statusOK, m.status.level, m.status.text)
				s.Equal([]string{tc.expected + " " + topic}, svc.takeCalls())
			}

			// Each is a function, as a key acts on what the one before it left.
			for _, tc := range []struct {
				run      func() tea.Cmd
				expected string
			}{
				{run: func() tea.Cmd { return press(m, keyGroups) }, expected: "group list"},
				{run: func() tea.Cmd { return submitForm(m, keyMoveGroup, "1") }, expected: "group set"},
				{run: func() tea.Cmd { return submitForm(m, keyDeleteGroup, answerYes) }, expected: "group delete"},
				{run: func() tea.Cmd { return step(m, submitForm(m, keyEnter, "1", "1h")) }, expected: "group read"},
				{run: func() tea.Cmd { return press(m, keyAck) }, expected: "group ack"},
				{run: func() tea.Cmd {
					m.reading.hold(stratusv1.OutputRecord{ID: 1})
					return submitForm(m, keyNack, "")
				}, expected: "group nack"},
			} {
				step(m, tc.run())
				s.NotEqual(statusFail, m.status.level, m.status.text)
				s.Equal([]string{tc.expected + " " + topic}, svc.takeCalls())
			}

			s.Equal(topic, m.session.topic)
			s.Equal(uint64(1), rewind(context.Background(), m.client, topic, 1))
			s.Equal([]string{"info " + topic}, svc.takeCalls())
		})
	}
}

// What arrives for the old topic after a switch changes nothing in the new
// one's view, but the result of a write is still reported, with its topic.
func (s *SeedSuite) TestLateAnswersOfOldTopic() {
	svc := newTopicServer(map[string][]string{"": {"plain-1"}, ordersTopic: {"order-1"}})
	m := s.topicModel(svc)
	appending := submitForm(m, "a", "9", "late")
	old := m.session
	s.load(m, svc, submitForm(m, keyTopic, ordersTopic))
	lines, info, before := len(m.lines), m.info, m.status

	record := stratusv1.OutputRecord{ID: 9, RawData: []byte("late")}
	for _, late := range []tea.Msg{
		infoMsg{info: stratusv1.StreamInfo{FSRecords: 99}},
		infoMsg{err: context.Canceled},
		seedMsg{records: []stratusv1.OutputRecord{record}, nextID: 10},
		tailMsg{event: tailEvent{record: record}},
		tailDoneMsg{},
	} {
		_, cmd := m.Update(sessionMsg{session: old, msg: late})
		s.Nil(cmd)
	}
	s.Len(m.lines, lines)
	s.Equal(info, m.info)
	s.Equal(before, m.status)
	s.True(m.online)
	s.Zero(m.received)

	// The write was not stopped by the switch.
	s.Nil(step(m, appending))
	s.Equal(status{text: "default stream: appended #1 (0 duplicate)", level: statusOK}, m.status)
	s.Len(m.lines, lines)
}

// An unknown topic is reported without going offline, and is loaded once an
// append creates it.
func (s *SeedSuite) TestUnknownTopic() {
	svc := newTopicServer(map[string][]string{"": {"plain-1"}})
	m := s.topicModel(svc)

	s.Nil(step(m, submitForm(m, keyTopic, ordersTopic)))
	s.Equal("topic orders does not exist, APPEND creates it", m.status.text)
	s.Contains(m.View().Content, "ONLINE")
	s.NotContains(m.View().Content, "link lost")

	// The info refresh does not hide what was reported since.
	m.status = status{text: "aborted"}
	s.Nil(step(m, m.fetchInfo()))
	s.Equal("aborted", m.status.text)

	s.load(m, svc, step(m, submitForm(m, "a", "1", "order-1")))
	s.Contains(m.View().Content, "order-1")
	s.Equal("appended #1 (0 duplicate)", m.status.text)
}

// The forms that change a topic name it, the topic form does not take a name
// the server refuses, and no name breaks the frame.
func (s *SeedSuite) TestTopicForms() {
	m := NewModel(s.T().Context(), nil, &options.Options{})
	m.Update(tea.WindowSizeMsg{Width: 100, Height: 30})

	s.Nil(submitForm(m, keyTopic, strings.Repeat("x", maxTopicBytes+1)))
	s.Equal("topic must be at most 127 bytes", m.status.text)
	s.Require().NotNil(m.form)
	press(m, keyEscape)

	for _, name := range []string{ordersTopic, strings.Repeat("x", maxTopicBytes), strings.Repeat("界", 42), "a\x1b[2Jb"} {
		s.Require().NotNil(submitForm(m, keyTopic, name))
		for _, key := range []string{"a", "d"} {
			press(m, key)
			s.Contains(m.form.title, withTopic("", m.session.topic))
			actual := m.View().Content
			s.Equal(30, lipgloss.Height(actual))
			s.LessOrEqual(lipgloss.Width(actual), 100)
			s.NotContains(actual, "\x1b[2J")
			press(m, keyEscape)
		}
	}
}

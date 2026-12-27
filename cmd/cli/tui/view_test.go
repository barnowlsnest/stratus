package tui

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type ViewSuite struct {
	suite.Suite
}

func TestViewSuite(t *testing.T) {
	suite.Run(t, new(ViewSuite))
}

func (s *ViewSuite) newModel(width, height int) *Model {
	m := NewModel(s.T().Context(), nil, &options.Options{Host: "127.0.0.1", Port: 8000})
	m.info = stratusv1.StreamInfo{
		Range:           stratusv1.Range{Start: 12, End: 4096},
		CachedRecords:   3200,
		FSRecords:       885,
		MaxRangeRecords: 128,
	}
	m.online = true
	m.updatedAt = time.Unix(0, 0)

	_, _ = m.Update(tea.WindowSizeMsg{Width: width, Height: height})

	for i := range 5 {
		m.append(recordLine(&m.styles, stratusv1.OutputRecord{
			ID:      uint64(4092 + i),
			RawData: []byte("payload"),
		}, time.Unix(0, 0)))
	}

	return m
}

// The frame must fill the terminal exactly: a taller or wider frame scrolls the
// alt screen and smears the panels.
func (s *ViewSuite) TestFrameFitsTerminal() {
	cases := []struct {
		name   string
		width  int
		height int
	}{
		{name: "wide", width: 160, height: 48},
		{name: "typical", width: 100, height: 30},
		{name: "short", width: 100, height: 14},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			m := s.newModel(tc.width, tc.height)

			actual := m.View().Content

			s.Equal(tc.height, lipgloss.Height(actual))
			s.LessOrEqual(lipgloss.Width(actual), tc.width)
		})
	}
}

func (s *ViewSuite) TestPanelsAndMenuRendered() {
	m := s.newModel(120, 32)

	actual := m.View().Content

	for _, expected := range []string{"STREAM", "INFO", "COMMANDS", "APPEND", "DELETE", "RECONCILE", "FIND", "TOPIC", "#00004092", "128 per ReadRange"} {
		s.Contains(actual, expected)
	}
}

// On a terminal too short for the hints every command is still listed.
func (s *ViewSuite) TestMenuFitsShortTerminal() {
	actual := s.newModel(100, 24).View().Content

	for _, item := range newMenu() {
		s.Contains(actual, "["+item.key+"]")
		s.NotContains(actual, item.hint)
	}
}

func (s *ViewSuite) TestFormOpensAndValidates() {
	m := s.newModel(120, 32)

	m.Update(tea.KeyPressMsg{Code: 'a', Text: "a"})
	s.Require().NotNil(m.form)
	s.Contains(m.View().Content, "DEDUP KEY")

	// Empty fields must be refused instead of issuing a call.
	s.Nil(m.submit())
	s.Equal(statusFail, m.status.level)
}

func (s *ViewSuite) TestSanitize() {
	cases := []struct {
		name     string
		data     string
		expected string
	}{
		{name: "printable", data: "hello", expected: "hello"},
		{name: "control chars", data: "a\nb\tc", expected: "a·b·c"},
		{name: "truncated", data: strings.Repeat("x", maxPayloadRunes+10), expected: strings.Repeat("x", maxPayloadRunes) + "…"},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.Equal(tc.expected, sanitize([]byte(tc.data)))
		})
	}
}

func (s *ViewSuite) TestFit() {
	cases := []struct {
		name     string
		in       string
		width    int
		expected string
	}{
		{name: "pads", in: "ab", width: 4, expected: "ab  "},
		{name: "exact", in: "abcd", width: 4, expected: "abcd"},
		{name: "truncates", in: "abcdef", width: 4, expected: "abc…"},
		{name: "zero", in: "abc", width: 0, expected: ""},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.Equal(tc.expected, fit(tc.in, tc.width))
		})
	}
}

// press sends keys to m one by one and returns the last command.
func press(m *Model, keys ...string) tea.Cmd {
	var cmd tea.Cmd
	for _, key := range keys {
		msg := tea.KeyPressMsg{Text: key, Code: rune(key[0])}
		switch key {
		case keyEscape:
			msg = tea.KeyPressMsg{Code: tea.KeyEscape}
		case keyEnter:
			msg = tea.KeyPressMsg{Code: tea.KeyEnter}
		case keyTab:
			msg = tea.KeyPressMsg{Code: tea.KeyTab}
		}
		_, cmd = m.Update(msg)
	}

	return cmd
}

// openFind opens a search from findStart through the form. No server is
// called: the test answers with a findMsg itself.
func (s *ViewSuite) openFind(m *Model) {
	s.T().Helper()

	press(m, keyFind)
	s.Require().NotNil(m.form)
	m.form.fields[0].input.SetValue(findStart)
	s.Require().NotNil(press(m, keyEnter))
	s.Require().NotNil(m.found)
}

// timedPage is a page of count records from id first on.
func timedPage(first uint64, count int, token string) stratusv1.TimePage {
	page := stratusv1.TimePage{NextToken: token}
	for i := range count {
		page.Records = append(page.Records, stratusv1.TimedRecord{
			ID: first + uint64(i), WrittenAt: time.Date(2026, 1, 2, 9, 0, 0, 5e6, time.UTC), RawData: []byte("found"),
		})
	}

	return page
}

const findStart = "2026-01-02T09:00:00Z"

// The find form needs a start and takes an empty end; both must be times
// options.ParseTime reads.
func (s *ViewSuite) TestFindForm() {
	cases := []struct {
		name     string
		start    string
		end      string
		expected string
	}{
		{name: "since start", start: findStart},
		{name: "range", start: findStart, end: "2026-01-02T12:00:00+02:00"},
		{name: "no start", expected: "start time is required"},
		{name: "bad start", start: "9am", expected: "start time: " + options.ErrTimeFormat.Error()},
		{name: "bad end", start: findStart, end: "10am", expected: "end time: " + options.ErrTimeFormat.Error()},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			m := s.newModel(120, 32)
			press(m, keyFind)
			m.form.fields[0].input.SetValue(tc.start)
			m.form.fields[1].input.SetValue(tc.end)
			cmd := press(m, keyEnter)

			if tc.expected != "" {
				s.Nil(cmd)
				s.Nil(m.found)
				s.Equal(tc.expected, m.status.text)

				return
			}
			s.NotNil(cmd)
			s.Require().NotNil(m.found)
			s.Equal(tc.start, m.found.start.Format(time.RFC3339))
			if tc.end == "" {
				s.True(m.found.end.IsZero())
			} else {
				s.Equal(tc.end, m.found.end.Format(time.RFC3339))
			}
		})
	}
}

// Results take the stream's place while live records keep arriving behind
// them; esc brings the stream back and only then quits.
func (s *ViewSuite) TestFindReplacesStream() {
	m := s.newModel(120, 32)
	s.openFind(m)
	m.Update(findMsg{found: m.found, page: timedPage(7, 2, "")})
	m.Update(tailMsg{event: tailEvent{record: stratusv1.OutputRecord{ID: 5000, RawData: []byte("live")}}})

	actual := m.View().Content
	for _, expected := range []string{"FIND ▏ 2 records ▏ end", "#00000007", "#00000008"} {
		s.Contains(actual, expected)
	}
	s.NotContains(actual, "#00005000")

	press(m, "k", "G")
	s.True(m.follow, "scrolling the results must not pause the stream")

	s.Nil(press(m, keyEscape))
	actual = m.View().Content
	s.Contains(actual, "STREAM ▏ LIVE")
	s.Contains(actual, "#00005000")
	s.NotContains(actual, "#00000007")

	quit := press(m, keyEscape)
	s.Require().NotNil(quit)
	s.IsType(tea.QuitMsg{}, quit())
}

// Write times are shown in the computer's time zone, also when that is another
// day than in UTC.
func (s *ViewSuite) TestFoundLineLocalTime() {
	local := time.Local
	time.Local = time.FixedZone("zone", 2*60*60)
	defer func() { time.Local = local }()

	m := s.newModel(120, 32)
	actual := foundLine(&m.styles, stratusv1.TimedRecord{ID: 1, WrittenAt: time.Date(2026, 1, 2, 23, 0, 0, 5e6, time.UTC)})
	s.Contains(actual, "2026-01-03 01:00:00.005")
}

// n loads a page only when there is one and none is on its way. A page goes
// below the ones shown without moving the view.
func (s *ViewSuite) TestFindNextPage() {
	m := s.newModel(120, 32)
	s.openFind(m)
	s.Nil(press(m, keyNextPage), "first page still loading")

	m.Update(findMsg{found: m.found, page: timedPage(1, 100, "next")})
	s.Contains(m.View().Content, "100 records ▏ more [n]")
	s.NotNil(press(m, keyNextPage))
	s.Contains(m.View().Content, "loading…")
	s.Nil(press(m, keyNextPage), "second page still loading")

	m.Update(findMsg{found: m.found, page: timedPage(101, 5, "")})
	actual := m.View().Content
	s.Contains(actual, "105 records ▏ end")
	s.Contains(actual, "#00000001")
	s.Nil(press(m, keyNextPage), "no more pages")

	press(m, "G")
	s.Contains(m.View().Content, "#00000105")
}

// The results keep the newest maxViewerLines rows, and the rows on screen stay
// put when older ones are dropped.
func (s *ViewSuite) TestFindDropsOldestRows() {
	m := s.newModel(120, 32)
	s.openFind(m)
	m.Update(findMsg{found: m.found, page: timedPage(1, maxViewerLines, "next")})
	press(m, "G")
	before := m.found.viewer.View()

	m.Update(findMsg{found: m.found, page: timedPage(maxViewerLines+1, 10, "")})
	s.Len(m.found.lines, maxViewerLines)
	s.Equal(maxViewerLines+10, m.found.count)
	s.Equal(before, m.found.viewer.View())
}

// A failed page keeps the records already found, and an empty result says so.
func (s *ViewSuite) TestFindOutcomes() {
	m := s.newModel(120, 32)
	s.openFind(m)
	m.Update(findMsg{found: m.found, page: timedPage(1, 2, "next")})
	m.Update(findMsg{found: m.found, err: errors.New("gone")})
	s.Equal(status{text: "find failed: gone", level: statusFail}, m.status)
	actual := m.View().Content
	s.Contains(actual, "2 records ▏ failed")
	s.Contains(actual, "#00000002")

	s.openFind(m)
	m.Update(findMsg{found: m.found})
	s.Equal(status{text: "no records found", level: statusOK}, m.status)
}

// A page of a search that was closed or replaced is dropped.
func (s *ViewSuite) TestFindLateAnswer() {
	m := s.newModel(120, 32)
	s.openFind(m)
	first := m.found
	late := findMsg{found: first, page: timedPage(1, 2, "")}

	press(m, keyEscape)
	m.Update(late)
	s.Nil(m.found)
	s.Equal("live stream", m.status.text)

	s.openFind(m)
	m.Update(late)
	s.True(m.found.loading)
	s.Zero(m.found.count)
}

// The frame fills the terminal with results open, before and after a resize.
func (s *ViewSuite) TestFindFrameFitsTerminal() {
	m := s.newModel(160, 48)
	s.openFind(m)
	m.Update(findMsg{found: m.found, page: timedPage(1, 100, "next")})

	for _, size := range [][2]int{{160, 48}, {100, 30}, {100, 14}} {
		s.Run(fmt.Sprintf("%dx%d", size[0], size[1]), func() {
			m.Update(tea.WindowSizeMsg{Width: size[0], Height: size[1]})
			actual := m.View().Content
			s.Equal(size[1], lipgloss.Height(actual))
			s.LessOrEqual(lipgloss.Width(actual), size[0])

			// The viewer fits the panel, so its last row is not cut off.
			press(m, "G")
			s.Contains(m.View().Content, "#00000100")
		})
	}
}

// A short time in the form is turned into a time once: every page of the search
// uses the same one.
func (s *ViewSuite) TestFindShortTime() {
	m := s.newModel(120, 32)
	press(m, keyFind)
	m.form.fields[0].input.SetValue("1h")
	m.form.fields[1].input.SetValue("30m")
	press(m, keyEnter)
	s.Require().NotNil(m.found)

	start := m.found.start
	s.WithinDuration(time.Now().Add(-time.Hour), start, time.Minute)
	s.Equal(30*time.Minute, m.found.end.Sub(start))

	m.Update(findMsg{found: m.found, page: timedPage(1, 2, "next")})
	press(m, keyNextPage)
	s.Equal(start, m.found.start)
}

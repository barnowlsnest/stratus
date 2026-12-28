package tui

import (
	"context"
	"fmt"
	"strings"

	tea "charm.land/bubbletea/v2"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// topicList is the server's topics, shown while the topic form is open.
type topicList struct {
	names []string
	err   error
	// selected is the topic chosen with the arrows, -1 while the name is typed.
	selected int
	// text is what the input held once selected was put into it. The input
	// replaces characters it cannot show, so it may differ from the name.
	text   string
	loaded bool
}

// topicsMsg carries the names for the topic form.
type topicsMsg struct {
	names []string
	err   error
}

func listTopicsCmd(ctx context.Context, client *stratusv1.Client) tea.Cmd {
	return func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		names, err := client.ListTopics(callCtx)

		return topicsMsg{names: names, err: err}
	}
}

// chooseTopic moves through the topics on an arrow key and puts the one it gets
// to into the form.
func (m *Model) chooseTopic(key string) bool {
	if key != keyUp && key != keyDown {
		return false
	}
	if len(m.topics.names) == 0 {
		return true
	}

	step := 1
	if key == keyUp {
		step = -1
	}
	if m.topics.selected < 0 && step < 0 {
		m.topics.selected = 0
	}
	m.topics.selected = moved(m.topics.selected, step, len(m.topics.names))

	input := &m.form.fields[0].input
	input.SetValue(m.topics.names[m.topics.selected])
	input.CursorEnd()
	m.topics.text = input.Value()

	return true
}

// typed drops the choice once the input holds something else.
func (t *topicList) typed(f *form) {
	if f.kind == cmdTopic && f.fields[0].input.Value() != t.text {
		t.selected = -1
	}
}

// chosen is the name of the topic chosen with the arrows.
func (t *topicList) chosen() (name string, ok bool) {
	if t.selected < 0 || t.selected >= len(t.names) {
		return "", false
	}

	return t.names[t.selected], true
}

func (t *topicList) title() string {
	return fmt.Sprintf("TOPICS ▏ %d", len(t.names))
}

func (t *topicList) rows(s *styles) []string {
	switch {
	case t.err != nil:
		return []string{s.err.Render("topics unavailable: " + sanitize([]byte(reason(t.err))))}
	case !t.loaded:
		return []string{s.dim.Render("loading…")}
	}

	rows := make([]string, 0, len(t.names))
	for _, name := range t.names {
		if name == "" {
			rows = append(rows, s.dim.Render(strings.ToUpper(topicName(name))))

			continue
		}
		rows = append(rows, s.value.Render(sanitize([]byte(name))))
	}

	return rows
}

// moved is the index step away from selected in a list of count, going round at
// its ends.
func moved(selected, step, count int) int {
	if count == 0 {
		return 0
	}

	return (selected + step + count) % count
}

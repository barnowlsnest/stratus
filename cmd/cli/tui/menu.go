package tui

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type commandKind int

const (
	cmdAppend commandKind = iota
	cmdDelete
	cmdReconcile
	cmdFind
	cmdTopic
	cmdGroups
	// The commands below are not in the menu but in the group screens.
	cmdNewGroup
	cmdReadGroup
	cmdNack
	cmdMoveGroup
	cmdDeleteGroup
)

// maxTopicBytes and maxGroupBytes are the longest names the server takes.
const (
	maxTopicBytes = 127
	maxGroupBytes = 127
)

// Command labels, shared by the menu and the form header.
const (
	labelAppend    = "APPEND"
	labelDelete    = "DELETE"
	labelReconcile = "RECONCILE"
	labelFind      = "FIND"
	labelTopic     = "TOPIC"
	labelGroups    = "GROUPS"
)

type menuItem struct {
	kind  commandKind
	key   string
	label string
	hint  string
}

func newMenu() []menuItem {
	return []menuItem{
		{kind: cmdAppend, key: "a", label: labelAppend, hint: "push a record onto the stream"},
		{kind: cmdDelete, key: "d", label: labelDelete, hint: "truncate the stream up to an id"},
		{kind: cmdReconcile, key: "r", label: labelReconcile, hint: "rebuild the in-memory cache"},
		{kind: cmdFind, key: keyFind, label: labelFind, hint: "read records by write time"},
		{kind: cmdTopic, key: keyTopic, label: labelTopic, hint: "switch to another topic"},
		{kind: cmdGroups, key: keyGroups, label: labelGroups, hint: "consumer groups of the topic"},
	}
}

type field struct {
	label       string
	placeholder string
	numeric     bool
	// isTime makes the form refuse what options.ParseTime does, and optional
	// lets the field stay empty.
	isTime bool
	// isDuration makes the form refuse what time.ParseDuration does, and isYes
	// anything but yes.
	isDuration bool
	isYes      bool
	optional   bool
	// maxBytes is the longest value the form takes; 0 has no limit.
	maxBytes int
	input    textinput.Model
}

// form collects the arguments of a command that needs them.
type form struct {
	kind    commandKind
	title   string
	fields  []field
	focused int
	// group and records are what a form of a group screen acts on, fixed when it
	// opens: the screen keeps changing behind it.
	group   string
	records []stratusv1.OutputRecord
}

func newForm(kind commandKind, s *styles, width int) *form {
	var f form

	switch kind {
	case cmdAppend:
		f = form{
			kind:  kind,
			title: labelAppend,
			fields: []field{
				{label: "DEDUP KEY", placeholder: "uint64", numeric: true},
				{label: "PAYLOAD", placeholder: "raw data"},
			},
		}
	case cmdDelete:
		f = form{
			kind:  kind,
			title: labelDelete,
			fields: []field{
				{label: "END ID", placeholder: "truncate up to id", numeric: true},
			},
		}
	case cmdFind:
		f = form{
			kind:  kind,
			title: labelFind,
			fields: []field{
				{label: "START TIME", placeholder: "1h, 09:00, 2026-01-02 09:00", isTime: true},
				{label: "END TIME", placeholder: "empty: since start", isTime: true, optional: true},
			},
		}
	case cmdTopic:
		f = form{
			kind:   kind,
			title:  labelTopic,
			fields: []field{{label: labelTopic, placeholder: "empty: default stream", maxBytes: maxTopicBytes, optional: true}},
		}
	case cmdReconcile, cmdGroups:
		return nil
	default:
		f = groupForm(kind)
	}

	inputStyles := textinput.DefaultDarkStyles()
	inputStyles.Focused.Prompt = s.accent
	inputStyles.Focused.Text = s.value
	inputStyles.Focused.Placeholder = s.dim
	inputStyles.Blurred.Prompt = s.dim
	inputStyles.Blurred.Text = s.menuItem
	inputStyles.Blurred.Placeholder = s.dim
	inputStyles.Cursor.Color = lipgloss.Color(colorCyan)

	for i := range f.fields {
		input := textinput.New()
		input.Prompt = "▓ "
		input.Placeholder = f.fields[i].placeholder
		input.SetStyles(inputStyles)
		input.SetWidth(width)
		f.fields[i].input = input
	}

	f.fields[0].input.Focus()

	return &f
}

func (f *form) next() {
	f.fields[f.focused].input.Blur()
	f.focused = (f.focused + 1) % len(f.fields)
	f.fields[f.focused].input.Focus()
}

func (f *form) prev() {
	f.fields[f.focused].input.Blur()
	f.focused = (f.focused - 1 + len(f.fields)) % len(f.fields)
	f.fields[f.focused].input.Focus()
}

func (f *form) update(msg tea.Msg) tea.Cmd {
	input, cmd := f.fields[f.focused].input.Update(msg)
	f.fields[f.focused].input = input

	return cmd
}

// values validates the form and returns the raw field values in order.
func (f *form) values() (values []string, err error) {
	values = make([]string, 0, len(f.fields))

	for i := range f.fields {
		value := strings.TrimSpace(f.fields[i].input.Value())
		if value == "" && f.fields[i].optional {
			values = append(values, value)

			continue
		}
		if value == "" {
			return nil, fmt.Errorf("%s is required", strings.ToLower(f.fields[i].label))
		}

		if limit := f.fields[i].maxBytes; limit > 0 && len(value) > limit {
			return nil, fmt.Errorf("%s must be at most %d bytes", strings.ToLower(f.fields[i].label), limit)
		}

		if f.fields[i].numeric {
			if _, err = strconv.ParseUint(value, 10, 64); err != nil {
				return nil, fmt.Errorf("%s must be a uint64", strings.ToLower(f.fields[i].label))
			}
		}

		if f.fields[i].isTime {
			if _, _, err = options.ParseTime(value, time.Now()); err != nil {
				return nil, fmt.Errorf("%s: %w", strings.ToLower(f.fields[i].label), err)
			}
		}

		if f.fields[i].isDuration {
			if _, err = time.ParseDuration(value); err != nil {
				return nil, fmt.Errorf("%s must be a duration such as 30s", strings.ToLower(f.fields[i].label))
			}
		}

		if f.fields[i].isYes && value != answerYes {
			return nil, fmt.Errorf("type %s to confirm", answerYes)
		}

		values = append(values, value)
	}

	return values, nil
}

// view shows the form in height rows, those around the focused field when not
// all fit.
func (f *form) view(s *styles, width, height int) string {
	rows := make([]string, 0, len(f.fields)*3+2)
	rows = append(rows, s.formLabel.Render("┤ "+f.title+" ├"), "")

	for i := range f.fields {
		marker := s.dim.Render("  ")
		if i == f.focused {
			marker = s.accent.Render("▶ ")
		}

		rows = append(rows,
			marker+s.label.Render(f.fields[i].label),
			"  "+f.fields[i].input.View(),
			"",
		)
	}

	rows = append(rows, s.formHint.Render(fit("enter run · tab field · esc abort", width)))

	if len(rows) > height {
		// A field takes three rows, below the title and an empty one.
		first := 2 + 3*f.focused
		if height > 2 {
			first--
		}
		first = max(0, min(first, len(rows)-height))
		rows = rows[first:min(len(rows), first+height)]
	}

	return lipgloss.JoinVertical(lipgloss.Left, rows...)
}

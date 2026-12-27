package tui

import (
	"context"
	"fmt"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

// session is one visit to a topic. Switching topics ends it and starts another,
// so what still arrives for the old one can be told apart.
type session struct {
	// topic is empty for the default stream.
	topic string
	// ctx yields the context of the session's reads, which stop ends.
	ctx  func() context.Context
	stop context.CancelFunc
}

// sessionMsg is a message with the session it was asked for in.
type sessionMsg struct {
	session *session
	msg     tea.Msg
}

// writeResult is a message that reports a command that changes the topic.
type writeResult interface {
	outcome() status
}

// infoMsg carries a fresh snapshot of the stream state.
type infoMsg struct {
	info stratusv1.StreamInfo
	err  error
}

// seedMsg carries the tail of the stream shown when the viewer starts, and the
// id the live tail must resume from.
type seedMsg struct {
	records []stratusv1.OutputRecord
	nextID  uint64
	err     error
}

// tailMsg carries one event of the live tail.
type tailMsg struct {
	event tailEvent
}

// tailDoneMsg is delivered when the live tail stops for good.
type tailDoneMsg struct{}

// addMsg, deleteMsg and reconcileMsg report the outcome of a menu command.
type addMsg struct {
	res stratusv1.AddResult
	err error
}

func (msg addMsg) outcome() status {
	if msg.err != nil {
		return status{text: "append failed: " + reason(msg.err), level: statusFail}
	}

	return status{
		text:  fmt.Sprintf("appended #%d (%d duplicate)", msg.res.AddedRecords.End, msg.res.DuplicateRecords),
		level: statusOK,
	}
}

type deleteMsg struct {
	res stratusv1.DeleteResult
	err error
}

func (msg deleteMsg) outcome() status {
	if msg.err != nil {
		return status{text: "delete failed: " + reason(msg.err), level: statusFail}
	}

	return status{
		text:  fmt.Sprintf("deleted #%d → #%d", msg.res.DeletedRecords.Start, msg.res.DeletedRecords.End),
		level: statusOK,
	}
}

type reconcileMsg struct {
	rng stratusv1.Range
	err error
}

func (msg reconcileMsg) outcome() status {
	if msg.err != nil {
		return status{text: "reconcile failed: " + reason(msg.err), level: statusFail}
	}

	return status{
		text:  fmt.Sprintf("cache reconciled #%d → #%d", msg.rng.Start, msg.rng.End),
		level: statusOK,
	}
}

// findMsg carries one page of the search shown in found.
type findMsg struct {
	found *results
	page  stratusv1.TimePage
	err   error
}

// tickMsg drives the info refresh and the throughput meter.
type tickMsg time.Time

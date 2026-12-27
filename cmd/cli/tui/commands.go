package tui

import (
	"context"
	"errors"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const (
	// infoInterval is how often the info panel and the throughput meter refresh.
	infoInterval = time.Second
	// callTimeout bounds a single command issued from the menu.
	callTimeout = 5 * time.Second
	// seedRecords is how much history the viewer shows on start.
	seedRecords = 200
)

func tickCmd() tea.Cmd {
	return tea.Tick(infoInterval, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func fetchInfoCmd(ctx context.Context, client *stratusv1.Client, topic string) tea.Cmd {
	return func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		info, err := client.GetStreamInfo(callCtx, stratusv1.WithTopic(topic))

		return infoMsg{info: info, err: err}
	}
}

// errSeedIncomplete reports a seed read that ended without error before the
// last record it asked for, such as at its timeout.
var errSeedIncomplete = errors.New("history read ended early")

// seedCmd loads the last records of the stream so the viewer is not empty
// before the first live append arrives. It reads them with ReadOffset, which,
// unlike ReadRange, is not held to the server's max_range_records. A read that
// stops partway keeps the records it got and reports why, and the live tail
// resumes after the last record it got (from startID if none), so the records
// it missed are not skipped.
func seedCmd(ctx context.Context, client *stratusv1.Client, topic string, rng stratusv1.Range) tea.Cmd {
	return func() tea.Msg {
		if rng.End == 0 {
			return seedMsg{nextID: 1}
		}

		startID := rng.Start
		if rng.End >= seedRecords && rng.End-seedRecords+1 > startID {
			startID = rng.End - seedRecords + 1
		}
		if startID == 0 {
			startID = 1
		}

		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		records, err := readSeed(callCtx, client, topic, startID, rng.End)

		nextID := startID
		if len(records) > 0 {
			nextID = records[len(records)-1].ID + 1
		}

		return seedMsg{records: records, nextID: nextID, err: err}
	}
}

// readSeed reads startID through endID with one ReadOffset and returns the
// records it got, with the error that stopped it before endID, if any.
func readSeed(
	ctx context.Context, client *stratusv1.Client, topic string, startID, endID uint64,
) ([]stratusv1.OutputRecord, error) {
	// ReadOffset sends one record fewer than max_records.
	tail, err := client.ReadOffset(ctx, startID, endID-startID+2, callTimeout, stratusv1.WithTopic(topic))
	if err != nil {
		return nil, err
	}

	records := make([]stratusv1.OutputRecord, 0, endID-startID+1)
	for record := range tail.Records() {
		records = append(records, record)
	}

	if err := tail.Err(); err != nil {
		return records, err
	}
	if len(records) == 0 || records[len(records)-1].ID < endID {
		return records, errSeedIncomplete
	}

	return records, nil
}

func waitTailCmd(events <-chan tailEvent) tea.Cmd {
	return func() tea.Msg {
		event, ok := <-events
		if !ok {
			return tailDoneMsg{}
		}

		return tailMsg{event: event}
	}
}

func addCmd(ctx context.Context, client *stratusv1.Client, topic string, key uint64, data string) tea.Cmd {
	return func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		res, err := client.Add(callCtx, []stratusv1.InputRecord{{DedupKey: key, RawData: []byte(data)}}, stratusv1.WithTopic(topic))

		return addMsg{res: res, err: err}
	}
}

func deleteCmd(ctx context.Context, client *stratusv1.Client, topic string, endID uint64) tea.Cmd {
	return func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		res, err := client.Delete(callCtx, endID, stratusv1.WithTopic(topic))

		return deleteMsg{res: res, err: err}
	}
}

// findCmd loads the next page of found, or its first one.
func findCmd(ctx context.Context, client *stratusv1.Client, topic string, found *results) tea.Cmd {
	start, end, token := found.start, found.end, found.token

	return func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		page, err := client.FindByTime(callCtx, start, end, token, stratusv1.WithTopic(topic))

		return findMsg{found: found, page: page, err: err}
	}
}

func reconcileCmd(ctx context.Context, client *stratusv1.Client, topic string) tea.Cmd {
	return func() tea.Msg {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		defer cancel()

		rng, err := client.ReconcileCache(callCtx, stratusv1.WithTopic(topic))

		return reconcileMsg{rng: rng, err: err}
	}
}

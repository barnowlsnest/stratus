package commands

import (
	"context"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type findOptions struct {
	StartTime   string        `name:"start-time" required:"true" usage:"earliest write time, RFC 3339, e.g. 2026-01-02T09:00:00Z"`
	EndTime     string        `name:"end-time" usage:"latest write time, RFC 3339, itself included; empty reads every record since --start-time"`
	PageToken   string        `name:"page-token" usage:"next_token of the previous page, used with the same times and topic"`
	ReadTimeout time.Duration `name:"read-timeout" default:"5s" usage:"longest wait for the page; 0 or less waits without a limit (default 5s)"`
	Topic       string        `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
}

func NewFind(client *stratusv1.Client) (*cobra.Command, error) {
	findCmd := &cobra.Command{
		Use:   "find",
		Short: "Find records by write time, one page per call",
		Args:  cobra.NoArgs,
	}

	opts := new(findOptions)
	load, err := bindOptions(findCmd, opts)
	if err != nil {
		return nil, err
	}
	findCmd.RunE = runFindFunc(client, opts, load)

	return findCmd, nil
}

func runFindFunc(client *stratusv1.Client, opts *findOptions, load func() error) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := load(); err != nil {
			return err
		}

		start, err := parseTime("start-time", opts.StartTime)
		if err != nil {
			return err
		}

		end, err := parseTime("end-time", opts.EndTime)
		if err != nil {
			return err
		}

		if opts.ReadTimeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, opts.ReadTimeout)
			defer cancel()
		}

		page, err := client.FindByTime(ctx, start, end, opts.PageToken, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		for _, record := range page.Records {
			sharedlog.Info("record",
				logger.Uint64Field("id", record.ID),
				logger.StringField("written_at", record.WrittenAt.Format(time.RFC3339Nano)),
				logger.StringField("data", string(record.RawData)),
			)
		}
		if page.NextToken != "" {
			sharedlog.Info("more records", logger.StringField("next_token", page.NextToken))
		}

		return nil
	}
}

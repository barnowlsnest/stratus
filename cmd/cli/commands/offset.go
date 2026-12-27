package commands

import (
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type offsetOptions struct {
	StartID     string        `name:"start-id" short:"s" required:"true" usage:"id of the first record to read"`
	MaxRecords  string        `name:"max-records" short:"m" required:"true" usage:"maximum number of records to read before exiting"`
	ReadTimeout time.Duration `name:"read-timeout" default:"5s" usage:"maximum duration to wait for new records before exiting (default 5s)"`
	Topic       string        `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
}

func NewOffset(client *stratusv1.Client) (*cobra.Command, error) {
	tailCmd := &cobra.Command{
		Use:     "offset",
		Short:   "Tail the stream",
		Aliases: []string{},
		Args:    cobra.NoArgs,
	}

	opts := new(offsetOptions)
	load, err := bindOptions(tailCmd, opts)
	if err != nil {
		return nil, err
	}
	tailCmd.RunE = runOffsetFunc(client, opts, load)

	return tailCmd, nil
}

func runOffsetFunc(client *stratusv1.Client, opts *offsetOptions, load func() error) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := load(); err != nil {
			return err
		}

		startID, err := parseUint("start-id", opts.StartID)
		if err != nil {
			return err
		}

		maxRecords, err := parseUint("max-records", opts.MaxRecords)
		if err != nil {
			return err
		}

		tail, err := client.ReadOffset(ctx, startID, maxRecords, opts.ReadTimeout, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			for r := range tail.Records() {
				sharedlog.Info("record",
					logger.Uint64Field("id", r.ID),
					logger.StringField("data", string(r.RawData)),
				)
			}
		}()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			if err := ctx.Err(); err != nil {
				return err
			}

			// Why the server ended the read, such as UNAVAILABLE when it shut
			// down; nil after a normal end.
			return tail.Err()
		}
	}
}

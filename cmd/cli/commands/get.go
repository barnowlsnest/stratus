package commands

import (
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type getOptions struct {
	StartID     string        `name:"start-id" usage:"id of the first record to read"`
	EndID       string        `name:"end-id" usage:"id of the last record to read"`
	ReadTimeout time.Duration `name:"read-timeout" default:"5s" usage:"timeout for reading new records (default 5s)"`
	Topic       string        `name:"topic" usage:"topic to use; empty is the default stream"`
}

func NewGet(client *stratusv1.Client) (*cobra.Command, error) {
	getCmd := &cobra.Command{
		Use:     "get",
		Short:   "Get a record from the stream",
		Aliases: []string{"g", "read", "range"},
		Args:    cobra.NoArgs,
	}

	opts := new(getOptions)
	load, err := bindOptions(getCmd, opts, flagStartID, flagEndID)
	if err != nil {
		return nil, err
	}
	getCmd.RunE = runGetFunc(client, opts, load)

	return getCmd, nil
}

func runGetFunc(client *stratusv1.Client, opts *getOptions, load func() error) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := load(); err != nil {
			return err
		}

		startID, err := parseUint(flagStartID, opts.StartID)
		if err != nil {
			return err
		}

		endID, err := parseUint(flagEndID, opts.EndID)
		if err != nil {
			return err
		}

		records, err := client.ReadRange(ctx, startID, endID, opts.ReadTimeout, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		for _, record := range records {
			sharedlog.Info("record",
				logger.Uint64Field("id", record.ID),
				logger.StringField("data", string(record.RawData)),
			)
		}

		return nil
	}
}

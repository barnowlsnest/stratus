package commands

import (
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type infoOptions struct {
	Topic string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
}

func NewInfo(client *stratusv1.Client) (*cobra.Command, error) {
	infoCmd := &cobra.Command{
		Use:     "info",
		Short:   "Info about the stream",
		Aliases: []string{"i"},
		Args:    cobra.NoArgs,
	}

	opts := new(infoOptions)
	load, err := bindOptions(infoCmd, opts)
	if err != nil {
		return nil, err
	}
	infoCmd.RunE = runInfoFunc(client, opts, load)

	return infoCmd, nil
}

func runInfoFunc(client *stratusv1.Client, opts *infoOptions, load func() error) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := load(); err != nil {
			return err
		}

		res, err := client.GetStreamInfo(ctx, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		sharedlog.Info("stream info",
			logger.Uint64Field("start", res.Range.Start),
			logger.Uint64Field("end", res.Range.End),
			logger.Uint64Field("in_memory", res.CachedRecords),
			logger.Uint64Field("on_disk", res.FSRecords),
			logger.Uint64Field("max_range_records", res.MaxRangeRecords),
		)

		return nil
	}
}

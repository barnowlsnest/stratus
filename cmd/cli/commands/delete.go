package commands

import (
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type deleteOptions struct {
	EndID string `name:"end-id" short:"e" required:"true" usage:"id of the record to truncate the stream to"`
	Topic string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
}

func NewDelete(client *stratusv1.Client) (*cobra.Command, error) {
	deleteCmd := &cobra.Command{
		Use:     "delete",
		Short:   "Delete a record from the stream",
		Aliases: []string{"d", "del"},
		Args:    cobra.NoArgs,
	}

	opts := new(deleteOptions)
	load, err := bindOptions(deleteCmd, opts)
	if err != nil {
		return nil, err
	}
	deleteCmd.RunE = runDeleteFunc(client, opts, load)

	return deleteCmd, nil
}

func runDeleteFunc(client *stratusv1.Client, opts *deleteOptions, load func() error) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := load(); err != nil {
			return err
		}

		endID, err := parseUint("end-id", opts.EndID)
		if err != nil {
			return err
		}

		res, err := client.Delete(ctx, endID, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		sharedlog.Info("deleted",
			logger.Uint64Field("start", res.DeletedRecords.Start),
			logger.Uint64Field("end", res.DeletedRecords.End),
		)

		return nil
	}
}

package commands

import (
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type addOptions struct {
	Key   string `name:"key" short:"k" required:"true" usage:"dedup key"`
	Data  string `name:"data" short:"d" required:"true" usage:"data to add"`
	Topic string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
}

func NewAdd(client *stratusv1.Client) (*cobra.Command, error) {
	addCmd := &cobra.Command{
		Use:     "add",
		Short:   "Append a record to the stream",
		Aliases: []string{"a", "append"},
		Args:    cobra.NoArgs,
	}

	opts := new(addOptions)
	load, err := bindOptions(addCmd, opts)
	if err != nil {
		return nil, err
	}
	addCmd.RunE = runAddFunc(client, opts, load)

	return addCmd, nil
}

func runAddFunc(client *stratusv1.Client, opts *addOptions, load func() error) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := load(); err != nil {
			return err
		}

		key, err := parseUint("key", opts.Key)
		if err != nil {
			return err
		}

		records := []stratusv1.InputRecord{{DedupKey: key, RawData: []byte(opts.Data)}}

		res, err := client.Add(ctx, records, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		sharedlog.Info("added record to the stream",
			logger.Uint64Field("id", res.AddedRecords.End),
		)

		return nil
	}
}

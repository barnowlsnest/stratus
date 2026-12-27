package commands

import (
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type reconcileOptions struct {
	Topic string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
}

func NewReconcileCache(client *stratusv1.Client) (*cobra.Command, error) {
	reconcileCmd := &cobra.Command{
		Use:     "reconcile",
		Short:   "Reconcile the cache with the stream",
		Aliases: []string{"re", "rec"},
		Args:    cobra.NoArgs,
	}

	opts := new(reconcileOptions)
	load, err := bindOptions(reconcileCmd, opts)
	if err != nil {
		return nil, err
	}
	reconcileCmd.RunE = runReconcileFunc(client, opts, load)

	return reconcileCmd, nil
}

func runReconcileFunc(client *stratusv1.Client, opts *reconcileOptions, load func() error) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := load(); err != nil {
			return err
		}

		res, err := client.ReconcileCache(ctx, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		sharedlog.Info("im-memory cache reconciled",
			logger.Uint64Field("start", res.Start),
			logger.Uint64Field("end", res.End),
		)

		return nil
	}
}

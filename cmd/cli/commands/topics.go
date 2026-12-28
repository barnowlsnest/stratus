package commands

import (
	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

func NewTopics(client *stratusv1.Client) *cobra.Command {
	return &cobra.Command{
		Use:   "topics",
		Short: "List the topics; the default stream has an empty name",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			names, err := client.ListTopics(cmd.Context())
			if err != nil {
				return err
			}

			for _, name := range names {
				sharedlog.Info("topic", logger.StringField("name", name))
			}

			return nil
		},
	}
}

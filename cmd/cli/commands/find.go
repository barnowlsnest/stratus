package commands

import (
	"fmt"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

func NewFind(client *stratusv1.Client) (*cobra.Command, error) {
	findCmd := &cobra.Command{
		Use:   "find",
		Short: "Find records by write time, one page per call",
		Args:  cobra.NoArgs,
		RunE:  runFindFunc(client),
	}
	addTopicFlag(findCmd)

	findCmd.Flags().String(flagStart, "", "earliest write time, RFC 3339, e.g. 2026-01-02T09:00:00Z")
	findCmd.Flags().String(flagEnd, "", "latest write time, RFC 3339, itself included; empty reads every record since --start")
	findCmd.Flags().String(flagToken, "", "next_token of the previous page, used with the same --start, --end and --topic")
	if err := findCmd.MarkFlagRequired(flagStart); err != nil {
		return nil, err
	}

	return findCmd, nil
}

// timeFlag parses an RFC 3339 flag; an empty one is a zero time.
func timeFlag(cmd *cobra.Command, name string) (time.Time, error) {
	value, err := cmd.Flags().GetString(name)
	if err != nil || value == "" {
		return time.Time{}, err
	}

	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid --%s: %w", name, err)
	}

	return at, nil
}

func runFindFunc(client *stratusv1.Client) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, args []string) error {
		ctx := cmd.Context()
		if err := ctx.Err(); err != nil {
			return err
		}

		topic, err := topicOption(cmd)
		if err != nil {
			return err
		}

		start, err := timeFlag(cmd, flagStart)
		if err != nil {
			return err
		}

		end, err := timeFlag(cmd, flagEnd)
		if err != nil {
			return err
		}

		token, err := cmd.Flags().GetString(flagToken)
		if err != nil {
			return err
		}

		page, err := client.FindByTime(ctx, start, end, token, topic)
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

package commands

import (
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

const (
	flagKey         = "key"
	flagData        = "data"
	flagEndID       = "end-id"
	flagStartID     = "start-id"
	flagReadTimeout = "read-timeout"
	flagMaxRecords  = "max-records"
	flagInputFile   = "input-file"
	flagTopic       = "topic"
	flagStart       = "start"
	flagEnd         = "end"
	flagToken       = "token"
)

// addTopicFlag adds --topic to a command that calls the server.
func addTopicFlag(cmd *cobra.Command) {
	cmd.Flags().StringP(flagTopic, "t", "", "topic to use; empty is the default stream")
}

// topicOption returns the call option for the command's --topic.
func topicOption(cmd *cobra.Command) (stratusv1.CallOption, error) {
	name, err := cmd.Flags().GetString(flagTopic)
	if err != nil {
		return nil, err
	}

	return stratusv1.WithTopic(name), nil
}

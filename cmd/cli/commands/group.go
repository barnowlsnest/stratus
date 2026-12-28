package commands

import (
	"context"
	"errors"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/barnowlsnest/go-logslib/v2/pkg/sharedlog"
	"github.com/spf13/cobra"

	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type (
	groupReadOptions struct {
		Group      string        `name:"group" short:"g" required:"true" usage:"group to join; created if it does not exist"`
		StartID    string        `name:"start-id" short:"s" default:"0" usage:"first record a new group gets; 0 is the first in the topic"`
		MaxUnacked string        `name:"max-unacked" short:"m" required:"true" usage:"most records to hold at once"`
		AckTimeout time.Duration `name:"ack-timeout" required:"true" usage:"how long to hold a record before the read ends, such as 30s"`
		Ack        bool          `name:"ack" default:"false" usage:"ack each record once it is printed"`
		Topic      string        `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
	}

	groupAckOptions struct {
		Group string `name:"group" short:"g" required:"true" usage:"group that got the records"`
		IDs   string `name:"ids" short:"i" required:"true" usage:"ids of the records, separated by commas"`
		Topic string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
	}

	groupNackOptions struct {
		Group string        `name:"group" short:"g" required:"true" usage:"group that got the records"`
		IDs   string        `name:"ids" short:"i" required:"true" usage:"ids of the records, separated by commas"`
		Delay time.Duration `name:"delay" default:"0s" usage:"how long to wait before they are delivered again, at most 24h"`
		Topic string        `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
	}

	groupListOptions struct {
		Topic string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
	}

	groupSetOptions struct {
		Group  string `name:"group" short:"g" required:"true" usage:"group to move; it must have no members"`
		NextID string `name:"next-id" short:"n" required:"true" usage:"id of the next record the group gets"`
		Topic  string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
	}

	groupDeleteOptions struct {
		Group string `name:"group" short:"g" required:"true" usage:"group to delete; it must have no members"`
		Topic string `name:"topic" short:"t" usage:"topic to use; empty is the default stream"`
	}
)

// NewGroup is the group command with one subcommand per consumer group call.
func NewGroup(client *stratusv1.Client) (*cobra.Command, error) {
	groupCmd := &cobra.Command{
		Use:   "group",
		Short: "Read a topic through a consumer group, and manage its groups",
		Args:  cobra.NoArgs,
		RunE:  func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}

	readCmd, readErr := newCommand("read", "Join a group and print the records it gets until interrupted", groupRead(client))
	ackCmd, ackErr := newCommand("ack", "Mark records as processed", groupAck(client))
	nackCmd, nackErr := newCommand("nack", "Give records back to be delivered again", groupNack(client))
	listCmd, listErr := newCommand("list", "List the groups of a topic", groupList(client))
	setCmd, setErr := newCommand("set", "Choose the next record a group gets", groupSet(client))
	deleteCmd, deleteErr := newCommand("delete", "Delete a group", groupDelete(client))
	if err := errors.Join(readErr, ackErr, nackErr, listErr, setErr, deleteErr); err != nil {
		return nil, err
	}
	groupCmd.AddCommand(readCmd, ackCmd, nackCmd, listCmd, setCmd, deleteCmd)

	return groupCmd, nil
}

func groupRead(client *stratusv1.Client) func(context.Context, *groupReadOptions) error {
	return func(ctx context.Context, opts *groupReadOptions) error {
		startID, err := parseUint("start-id", opts.StartID)
		if err != nil {
			return err
		}
		maxUnacked, err := parseUint("max-unacked", opts.MaxUnacked)
		if err != nil {
			return err
		}

		// Leaves the group when an ack fails.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		topic := stratusv1.WithTopic(opts.Topic)
		tail, err := client.ReadGroup(ctx, opts.Group, startID, maxUnacked, opts.AckTimeout, topic)
		if err != nil {
			return err
		}

		for r := range tail.Records() {
			if err := ctx.Err(); err != nil {
				return err
			}

			sharedlog.Info("record",
				logger.Uint64Field("id", r.ID),
				logger.StringField("data", string(r.RawData)),
			)
			if !opts.Ack {
				continue
			}
			if err := client.AckGroup(ctx, opts.Group, []uint64{r.ID}, topic); err != nil {
				return err
			}
		}

		return tail.Err()
	}
}

func groupAck(client *stratusv1.Client) func(context.Context, *groupAckOptions) error {
	return func(ctx context.Context, opts *groupAckOptions) error {
		ids, err := parseIDs("ids", opts.IDs)
		if err != nil {
			return err
		}
		if err := client.AckGroup(ctx, opts.Group, ids, stratusv1.WithTopic(opts.Topic)); err != nil {
			return err
		}

		sharedlog.Info("acked", logger.StringField("group", opts.Group), logger.StringField("ids", opts.IDs))

		return nil
	}
}

func groupNack(client *stratusv1.Client) func(context.Context, *groupNackOptions) error {
	return func(ctx context.Context, opts *groupNackOptions) error {
		ids, err := parseIDs("ids", opts.IDs)
		if err != nil {
			return err
		}
		if err := client.NackGroup(ctx, opts.Group, ids, opts.Delay, stratusv1.WithTopic(opts.Topic)); err != nil {
			return err
		}

		sharedlog.Info("nacked", logger.StringField("group", opts.Group), logger.StringField("ids", opts.IDs))

		return nil
	}
}

func groupList(client *stratusv1.Client) func(context.Context, *groupListOptions) error {
	return func(ctx context.Context, opts *groupListOptions) error {
		infos, err := client.ListGroups(ctx, stratusv1.WithTopic(opts.Topic))
		if err != nil {
			return err
		}

		for _, info := range infos {
			sharedlog.Info("group",
				logger.StringField("name", info.Name),
				logger.Uint64Field("position", info.Position),
				logger.Uint64Field("lag", info.Lag),
				logger.Uint64Field("held", info.Held),
				logger.Uint64Field("delayed", info.Delayed),
				logger.Uint64Field("acked_ahead", info.AckedAhead),
				logger.Uint64Field("members", info.Members),
				logger.Uint64Field("removed_records", info.RemovedRecords),
			)
		}

		return nil
	}
}

func groupSet(client *stratusv1.Client) func(context.Context, *groupSetOptions) error {
	return func(ctx context.Context, opts *groupSetOptions) error {
		nextID, err := parseUint("next-id", opts.NextID)
		if err != nil {
			return err
		}
		if err := client.SetGroupPosition(ctx, opts.Group, nextID, stratusv1.WithTopic(opts.Topic)); err != nil {
			return err
		}

		sharedlog.Info("group moved", logger.StringField("group", opts.Group), logger.Uint64Field("next_id", nextID))

		return nil
	}
}

func groupDelete(client *stratusv1.Client) func(context.Context, *groupDeleteOptions) error {
	return func(ctx context.Context, opts *groupDeleteOptions) error {
		if err := client.DeleteGroup(ctx, opts.Group, stratusv1.WithTopic(opts.Topic)); err != nil {
			return err
		}

		sharedlog.Info("group deleted", logger.StringField("group", opts.Group))

		return nil
	}
}

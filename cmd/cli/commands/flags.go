package commands

import (
	"fmt"
	"strconv"
	"time"

	"github.com/barnowlsnest/go-configlib/v2/pkg/configs"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

const (
	flagKey        = "key"
	flagData       = "data"
	flagEndID      = "end-id"
	flagStartID    = "start-id"
	flagMaxRecords = "max-records"
	flagInputFile  = "input-file"
	flagTopic      = "topic"
	flagStartTime  = "start-time"
	flagEndTime    = "end-time"
)

// shorthands are the one-letter forms of the commands' flags, which
// go-configlib does not set.
var shorthands = map[string]string{
	flagKey:        "k",
	flagData:       "d",
	flagEndID:      "e",
	flagStartID:    "s",
	flagMaxRecords: "m",
	flagInputFile:  "f",
	flagTopic:      "t",
}

// bindOptions registers the flags of opts, a pointer to a struct with
// go-configlib tags, on cmd and marks those in required. The returned load
// fills opts from the flags, environment variables and defaults; call it when
// the command runs.
func bindOptions(cmd *cobra.Command, opts any, required ...string) (load func() error, err error) {
	config := viper.New()
	flags := pflag.NewFlagSet(cmd.Name(), pflag.ContinueOnError)
	if err := configs.Register(config, flags, opts); err != nil {
		return nil, fmt.Errorf("register flags of %s: %w", cmd.Name(), err)
	}
	if err := config.BindPFlags(flags); err != nil {
		return nil, fmt.Errorf("bind flags of %s: %w", cmd.Name(), err)
	}

	flags.VisitAll(func(f *pflag.Flag) {
		f.Shorthand = shorthands[f.Name]
		cmd.Flags().AddFlag(f)
	})
	for _, name := range required {
		if err := cmd.MarkFlagRequired(name); err != nil {
			return nil, err
		}
	}

	return func() error { return configs.Load(config, opts) }, nil
}

// parseUint parses the value of an ID, key or count flag. These are strings in
// the option structs because go-configlib has no uint64.
func parseUint(name, value string) (uint64, error) {
	n, err := strconv.ParseUint(value, 0, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid --%s: %w", name, err)
	}

	return n, nil
}

// parseTime parses the value of an RFC 3339 flag; an empty one is a zero time.
func parseTime(name, value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}

	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid --%s: %w", name, err)
	}

	return at, nil
}

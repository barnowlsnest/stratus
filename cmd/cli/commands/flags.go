package commands

import (
	"fmt"
	"reflect"
	"strconv"
	"time"

	"github.com/barnowlsnest/go-configlib/v2/pkg/configs"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// Tags of the option structs besides go-configlib's own, for what it does not
// support: short:"s" is a flag's one-letter form, required:"true" makes the
// command fail without the flag.
const (
	tagName     = "name"
	tagShort    = "short"
	tagRequired = "required"
)

// bindOptions registers the flags of opts, a pointer to a struct with
// go-configlib tags, on cmd. The returned load fills opts from the flags,
// environment variables and defaults; call it when the command runs.
func bindOptions[T any](cmd *cobra.Command, opts *T) (load func() error, err error) {
	config := viper.New()
	flags := pflag.NewFlagSet(cmd.Name(), pflag.ContinueOnError)
	if err := configs.Register(config, flags, opts); err != nil {
		return nil, fmt.Errorf("register flags of %s: %w", cmd.Name(), err)
	}
	if err := config.BindPFlags(flags); err != nil {
		return nil, fmt.Errorf("bind flags of %s: %w", cmd.Name(), err)
	}

	for _, field := range reflect.VisibleFields(reflect.TypeFor[T]()) {
		f := flags.Lookup(field.Tag.Get(tagName))
		if f == nil {
			continue
		}

		f.Shorthand = field.Tag.Get(tagShort)
		cmd.Flags().AddFlag(f)
		if field.Tag.Get(tagRequired) == "true" {
			if err := cmd.MarkFlagRequired(f.Name); err != nil {
				return nil, err
			}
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

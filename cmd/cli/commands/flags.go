package commands

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/barnowlsnest/go-configlib/v2/pkg/configs"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"

	"github.com/barnowlsnest/stratus/cmd/cli/options"
)

// Tags of the option structs. name and default are go-configlib's own; the
// others are for what it does not support: short:"s" is a flag's one-letter form, required:"true" makes the
// command fail without the flag.
const (
	tagName     = "name"
	tagDefault  = "default"
	tagShort    = "short"
	tagRequired = "required"
)

// bindOptions registers the flags of opts, a pointer to a struct with
// go-configlib tags, on cmd. The returned load fills opts from the flags
// and defaults; call it when the command runs. The environment variables
// go-configlib also binds are ignored: they are named after the flag alone, so
// a TOPIC set for another program would choose the topic a delete acts on.
func bindOptions[T any](cmd *cobra.Command, opts *T) (load func() error, err error) {
	config := viper.New()
	flags := pflag.NewFlagSet(cmd.Name(), pflag.ContinueOnError)
	if err := configs.Register(config, flags, opts); err != nil {
		return nil, fmt.Errorf("register flags of %s: %w", cmd.Name(), err)
	}
	if err := config.BindPFlags(flags); err != nil {
		return nil, fmt.Errorf("bind flags of %s: %w", cmd.Name(), err)
	}

	defaults := make(map[*pflag.Flag]string)
	for _, field := range reflect.VisibleFields(reflect.TypeFor[T]()) {
		f := flags.Lookup(field.Tag.Get(tagName))
		if f == nil {
			continue
		}

		defaults[f] = field.Tag.Get(tagDefault)
		f.Shorthand = field.Tag.Get(tagShort)
		cmd.Flags().AddFlag(f)
		if field.Tag.Get(tagRequired) == "true" {
			if err := cmd.MarkFlagRequired(f.Name); err != nil {
				return nil, err
			}
		}
	}

	return func() error {
		for f, value := range defaults {
			if !f.Changed {
				// Set outranks the environment.
				config.Set(f.Name, value)
			}
		}

		return configs.Load(config, opts)
	}, nil
}

// newCommand is a command without arguments that fills its options from the
// flags and passes them to run.
func newCommand[T any](use, short string, run func(ctx context.Context, opts *T) error) (*cobra.Command, error) {
	cmd := &cobra.Command{Use: use, Short: short, Args: cobra.NoArgs}

	opts := new(T)
	load, err := bindOptions(cmd, opts)
	if err != nil {
		return nil, err
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		if err := load(); err != nil {
			return err
		}

		return run(cmd.Context(), opts)
	}

	return cmd, nil
}

// parseUint parses the value of an ID, key or count flag. These are strings in
// the option structs because go-configlib has no uint64.
func parseUint(name, value string) (uint64, error) {
	n, err := strconv.ParseUint(value, 0, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid --%s %q: must be a non-negative integer", name, value)
	}

	return n, nil
}

// parseIDs parses the value of a flag that holds IDs separated by commas.
func parseIDs(name, value string) ([]uint64, error) {
	var ids []uint64
	for part := range strings.SplitSeq(value, ",") {
		id, err := parseUint(name, strings.TrimSpace(part))
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}

	return ids, nil
}

// parseTime parses the value of a time flag (see options.ParseTime); an empty
// one is a zero time. With fixed set it refuses a value that means another time
// on every call.
func parseTime(name, value string, fixed bool) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}

	at, relative, err := options.ParseTime(value, time.Now())
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid --%s %q: %w", name, value, err)
	}
	if fixed && relative {
		return time.Time{}, fmt.Errorf(
			"invalid --%s %q: with --page-token use the %s printed with the token", name, value, strings.ReplaceAll(name, "-", "_"))
	}

	return at, nil
}

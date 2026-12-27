package options

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/barnowlsnest/go-configlib/v2/pkg/configs"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

type Options struct {
	Host  string `name:"host" default:"127.0.0.1" usage:"stratus hostname"`
	Port  int    `name:"port" default:"8000" usage:"stratus port"`
	IsTUI bool   `name:"tui" default:"false" usage:"enable TUI"`
	// AuthToken is env-only (AUTH_TOKEN) so it never shows up in process args.
	AuthToken string `name:"auth_token" flag:"-" usage:"bearer token sent to stratus"`
	TLS       bool   `name:"tls" default:"false" usage:"connect over TLS"`
	TLSCAFile string `name:"tls_ca_file" usage:"PEM CA file to verify the server; implies --tls"`
	// MaxRecvMsgSize is the largest response in bytes the client accepts; it must
	// be at least the server's grpc_max_recv_msg_size + 10 bytes.
	MaxRecvMsgSize int `name:"max_recv_msg_size" default:"4194304" usage:"largest response in bytes the client accepts"`

	config *configs.Config
}

// Load resolves the global options from CLI flags, env vars and defaults, so
// they are usable before the command tree runs. It parses os.Args itself,
// ignoring the flags it does not own since those belong to the subcommands.
// The returned FlagSet is meant to be attached to the root command, which
// reparses and validates the very same flags.
func Load() (opts *Options, globalFlags *pflag.FlagSet, err error) {
	var cfg Options

	globalFlags = pflag.NewFlagSet("global", pflag.ContinueOnError)
	globalFlags.ParseErrorsAllowlist.UnknownFlags = true
	globalFlags.SetOutput(io.Discard)
	globalFlags.Usage = func() {}

	cfg.config = viper.New()
	if err = configs.Register(cfg.config, globalFlags, &cfg); err != nil {
		return nil, nil, fmt.Errorf("register global flags: %w", err)
	}

	// ErrHelp is not a failure: -h/--help is handled by cobra, which owns this
	// flag set next and prints the usage.
	if err = globalFlags.Parse(os.Args[1:]); err != nil && !errors.Is(err, pflag.ErrHelp) {
		return nil, nil, fmt.Errorf("parse global flags: %w", err)
	}

	if err = cfg.config.BindPFlags(globalFlags); err != nil {
		return nil, nil, fmt.Errorf("bind global flags: %w", err)
	}

	if err = configs.Load(cfg.config, &cfg); err != nil {
		return nil, nil, fmt.Errorf("load options: %w", err)
	}

	return &cfg, globalFlags, nil
}

// ErrTimeFormat is returned by ParseTime for a value in none of its formats.
var ErrTimeFormat = errors.New("use 1h, 09:00, 2026-01-02, 2026-01-02 09:00 or RFC 3339 like 2026-01-02T09:00:00Z")

// ParseTime reads a time typed by the user: a duration such as 1h, which is
// that long before now, a time of today, a date, a date with a time, or RFC
// 3339. All but the last are in now's time zone. relative is true for the first
// two, which mean another time when read later.
func ParseTime(value string, now time.Time) (at time.Time, relative bool, err error) {
	if ago, err := time.ParseDuration(value); err == nil && ago >= 0 {
		return now.Add(-ago), true, nil
	}

	if clock, err := time.Parse("15:04", value); err == nil {
		year, month, day := now.Date()

		return time.Date(year, month, day, clock.Hour(), clock.Minute(), 0, 0, now.Location()), true, nil
	}

	for _, layout := range []string{time.RFC3339, "2006-01-02 15:04", time.DateOnly} {
		if at, err := time.ParseInLocation(layout, value, now.Location()); err == nil {
			return at, false, nil
		}
	}

	return time.Time{}, false, ErrTimeFormat
}

func (o *Options) Config() *configs.Config {
	return o.config
}

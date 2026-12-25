package main

import (
	"errors"
	"fmt"

	"github.com/barnowlsnest/go-configlib/v2/pkg/configs"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

var errInvalidConfig = errors.New("invalid config")

type config struct {
	Base   string `name:"base" usage:"server binary to compare against (required)"`
	Head   string `name:"head" usage:"server binary with the change (required)"`
	Runs   int    `name:"runs" default:"6" usage:"runs per server and scenario; benchstat needs at least 4"`
	Tails  int    `name:"tails" default:"512" usage:"ReadOffset tails open at the same time"`
	Adds   int    `name:"adds" default:"1000" usage:"batches written in the live scenario, one every 10ms"`
	Rounds int    `name:"rounds" default:"30" usage:"reads per tail in the catch-up scenario"`
}

// loadConfig resolves the settings from the command line, parsed with flags,
// environment variables and defaults, in that order.
func loadConfig(flags *pflag.FlagSet) (*config, error) {
	cfg := &config{}
	if err := configs.ResolveWithFlagSet(viper.New(), flags, cfg); err != nil {
		return nil, err
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *config) validate() error {
	if c.Base == "" || c.Head == "" {
		return fmt.Errorf("%w: base and head are required", errInvalidConfig)
	}
	if min(c.Runs, c.Tails, c.Adds, c.Rounds) < 1 {
		return fmt.Errorf("%w: runs, tails, adds and rounds must be numbers of at least 1", errInvalidConfig)
	}

	return nil
}

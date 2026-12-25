package main

import (
	"io"
	"os"
	"testing"

	"github.com/barnowlsnest/go-configlib/v2/pkg/configs"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/suite"
)

type ConfigTestSuite struct {
	suite.Suite
}

func TestConfigSuite(t *testing.T) {
	suite.Run(t, new(ConfigTestSuite))
}

func (s *ConfigTestSuite) TestLoadConfig() {
	testCases := []struct {
		name        string
		args        []string
		env         map[string]string
		expected    *config
		expectedErr error
	}{
		{
			name:     "defaults",
			args:     []string{"--base", "a", "--head", "b"},
			expected: &config{Base: "a", Head: "b", Runs: 6, Tails: 512, Adds: 1000, Rounds: 30},
		},
		{
			name:     "a flag wins over the environment, which wins over a default",
			args:     []string{"--base", "a", "--head", "b", "--runs", "2"},
			env:      map[string]string{"RUNS": "9", "TAILS": "8"},
			expected: &config{Base: "a", Head: "b", Runs: 2, Tails: 8, Adds: 1000, Rounds: 30},
		},
		{name: "no head", args: []string{"--base", "a"}, expectedErr: errInvalidConfig},
		{name: "no base", args: []string{"--head", "b"}, expectedErr: errInvalidConfig},
		{name: "zero tails", args: []string{"--base", "a", "--head", "b", "--tails", "0"}, expectedErr: errInvalidConfig},
		{name: "negative runs", args: []string{"--base", "a", "--head", "b", "--runs", "-1"}, expectedErr: errInvalidConfig},
		{
			name:        "not a number in the environment",
			args:        []string{"--base", "a", "--head", "b"},
			env:         map[string]string{"ADDS": "many"},
			expectedErr: errInvalidConfig,
		},
		{name: "unknown flag", args: []string{"--nope"}, expectedErr: configs.ErrConfig},
		{name: "help", args: []string{"--help"}, expectedErr: pflag.ErrHelp},
	}

	args := os.Args
	defer func() { os.Args = args }()
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			for _, name := range []string{"BASE", "HEAD", "RUNS", "TAILS", "ADDS", "ROUNDS"} {
				s.T().Setenv(name, tc.env[name]) // an empty variable counts as unset
			}
			os.Args = append([]string{"loadcmp"}, tc.args...)
			flags := pflag.NewFlagSet("loadcmp", pflag.ContinueOnError)
			flags.SetOutput(io.Discard)

			actual, err := loadConfig(flags)

			s.Require().ErrorIs(err, tc.expectedErr)
			s.Equal(tc.expected, actual)
		})
	}
}

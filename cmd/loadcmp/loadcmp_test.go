package main

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/suite"
)

type LoadcmpTestSuite struct {
	suite.Suite
}

func TestLoadcmpSuite(t *testing.T) {
	suite.Run(t, new(LoadcmpTestSuite))
}

// TestRun runs both scenarios against a real server, built from this tree.
func (s *LoadcmpTestSuite) TestRun() {
	tmp := s.T().TempDir()
	s.T().Setenv("TMPDIR", tmp)
	s.T().Setenv("AUTH_TOKEN", "must not reach the server")
	bin := filepath.Join(s.T().TempDir(), "stratus")
	output, err := exec.Command("go", "build", "-o", bin, "../app/stratus.go").CombinedOutput()
	s.Require().NoError(err, string(output))

	var out bytes.Buffer
	args := []string{"--base", bin, "--head", bin, "--runs", "2", "--tails", "3", "--adds", "5", "--rounds", "2"}
	s.Require().NoError(run(s.T().Context(), args, &out, io.Discard))

	var actual []string
	for line := range strings.Lines(out.String()) {
		fields := strings.Fields(line)
		actual = append(actual, fields[0])
		s.NotContains(fields, "0.0", "peak RSS is missing: %s", line)
		s.Equal(strings.HasPrefix(line, "BenchmarkLive"), strings.Contains(line, "p99-us"), line)
	}
	expected := []string{
		"BenchmarkLive/build=base", "BenchmarkLive/build=head", "BenchmarkCatchUp/build=base", "BenchmarkCatchUp/build=head",
		"BenchmarkLive/build=head", "BenchmarkLive/build=base", "BenchmarkCatchUp/build=head", "BenchmarkCatchUp/build=base",
	}
	s.Equal(expected, actual)

	left, err := os.ReadDir(tmp)
	s.Require().NoError(err)
	s.Empty(left, "a run left its WAL behind")
}

func (s *LoadcmpTestSuite) TestRunServerFails() {
	tmp := s.T().TempDir()
	s.T().Setenv("TMPDIR", tmp)
	bin := filepath.Join(s.T().TempDir(), "broken")
	s.Require().NoError(os.WriteFile(bin, []byte("#!/bin/sh\nexit 3\n"), 0o700))

	begin := time.Now()
	err := run(s.T().Context(), []string{"--base", bin, "--head", bin}, io.Discard, io.Discard)

	s.Require().ErrorIs(err, errServerExited)
	s.ErrorContains(err, "exit status 3")
	s.Less(time.Since(begin), runTimeout/2, "it waited for a server that had exited")
	left, err := os.ReadDir(tmp)
	s.Require().NoError(err)
	s.Empty(left)
}

func (s *LoadcmpTestSuite) TestParseFlags() {
	testCases := []struct {
		name     string
		args     []string
		expected error
	}{
		{name: "valid", args: []string{"--base", "a", "--head", "b"}},
		{name: "help", args: []string{"--help"}, expected: pflag.ErrHelp},
		{name: "no head", args: []string{"--base", "a"}, expected: errInvalidFlags},
		{name: "no base", args: []string{"--head", "b"}, expected: errInvalidFlags},
		{name: "zero tails", args: []string{"--base", "a", "--head", "b", "--tails", "0"}, expected: errInvalidFlags},
		{name: "negative runs", args: []string{"--base", "a", "--head", "b", "--runs", "-1"}, expected: errInvalidFlags},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			_, actual := parseFlags(tc.args, io.Discard)
			s.ErrorIs(actual, tc.expected)
		})
	}
}

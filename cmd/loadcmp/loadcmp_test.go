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

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/stretchr/testify/suite"
)

type LoadcmpTestSuite struct {
	suite.Suite
}

func TestLoadcmpSuite(t *testing.T) {
	suite.Run(t, new(LoadcmpTestSuite))
}

func discardLog() *logger.Logger {
	return logger.New(logger.Config{Output: io.Discard})
}

// TestCompare runs both scenarios against a real server, built from this tree.
func (s *LoadcmpTestSuite) TestCompare() {
	tmp := s.T().TempDir()
	s.T().Setenv("TMPDIR", tmp)
	s.T().Setenv("AUTH_TOKEN", "must not reach the server")
	bin := filepath.Join(s.T().TempDir(), "stratus")
	output, err := exec.CommandContext(s.T().Context(), "go", "build", "-o", bin, "../app/stratus.go").CombinedOutput()
	s.Require().NoError(err, string(output))

	var out bytes.Buffer
	cfg := &config{Base: bin, Head: bin, Runs: 2, Tails: 3, Adds: 5, Rounds: 2}
	s.Require().NoError(compare(s.T().Context(), cfg, &out, discardLog()))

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

func (s *LoadcmpTestSuite) TestCompareServerFails() {
	tmp := s.T().TempDir()
	s.T().Setenv("TMPDIR", tmp)
	bin := filepath.Join(s.T().TempDir(), "broken")
	s.Require().NoError(os.WriteFile(bin, []byte("#!/bin/sh\nexit 3\n"), 0o700))

	begin := time.Now()
	cfg := &config{Base: bin, Head: bin, Runs: 1, Tails: 1, Adds: 1, Rounds: 1}
	err := compare(s.T().Context(), cfg, io.Discard, discardLog())

	s.Require().ErrorIs(err, errServerExited)
	s.ErrorContains(err, "exit status 3")
	s.Less(time.Since(begin), runTimeout/2, "it waited for a server that had exited")
	left, err := os.ReadDir(tmp)
	s.Require().NoError(err)
	s.Empty(left)
}

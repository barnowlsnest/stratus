// Command loadcmp runs the same load against two builds of the stratus server
// and prints the results in Go benchmark format, for benchstat to compare.
// `task load-compare` builds both servers and runs it.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"github.com/spf13/pflag"
)

// runTimeout bounds one run: starting a server, the load and stopping it.
const runTimeout = 3 * time.Minute

type (
	build struct {
		name string
		path string
	}

	scenario struct {
		name string
		run  func(ctx context.Context, s *server, cfg *config) (result, error)
	}
)

func main() {
	// The results go to stdout, so the log must not: sharedlog writes there.
	log := logger.New(logger.Config{Level: logger.InfoLevel, Format: logger.TextFormat, Output: os.Stderr})
	if err := run(log); err != nil {
		log.Fatal(err.Error())
	}
}

func run(log *logger.Logger) error {
	cfg, err := loadConfig(pflag.CommandLine)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return compare(ctx, cfg, os.Stdout, log)
}

// compare runs every scenario against both builds, cfg.Runs times each.
func compare(ctx context.Context, cfg *config, out io.Writer, log *logger.Logger) error {
	builds := []build{{name: "base", path: cfg.Base}, {name: "head", path: cfg.Head}}
	scenarios := []scenario{{name: "Live", run: live}, {name: "CatchUp", run: catchUp}}

	for i := range cfg.Runs {
		for _, sc := range scenarios {
			for j := range builds {
				// Alternate which build goes first, so that drift on the machine
				// affects both the same way.
				b := builds[(i+j)%len(builds)]
				log.Info("run started",
					logger.IntField("run", i+1),
					logger.IntField("runs", cfg.Runs),
					logger.StringField("scenario", sc.name),
					logger.StringField("build", b.name))

				res, used, err := runOnce(ctx, sc, b, cfg)
				if err != nil {
					return fmt.Errorf("%s, %s: %w", sc.name, b.name, err)
				}
				if _, err := fmt.Fprintln(out, benchLine(sc.name, b.name, res, used)); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// runOnce runs one scenario against a new server with an empty WAL.
func runOnce(ctx context.Context, sc scenario, b build, cfg *config) (res result, used usage, err error) {
	ctx, cancel := context.WithTimeout(ctx, runTimeout)
	defer cancel()

	s, err := startServer(ctx, b.path)
	if err != nil {
		return result{}, usage{}, err
	}

	res, runErr := sc.run(ctx, s, cfg)
	used, stopErr := s.stop()

	return res, used, errors.Join(runErr, stopErr)
}

// benchLine formats one run as a Go benchmark result.
func benchLine(scenarioName, buildName string, res result, used usage) string {
	line := fmt.Sprintf("Benchmark%s/build=%s 1 %d wall-ms %d server-cpu-ms %.1f peak-rss-MiB %d msgs",
		scenarioName, buildName, res.wall.Milliseconds(), used.cpu.Milliseconds(), used.peakRSS, res.msgs)
	if res.p99 > 0 {
		line += fmt.Sprintf(" %d p50-us %d p99-us", res.p50.Microseconds(), res.p99.Microseconds())
	}

	return line
}

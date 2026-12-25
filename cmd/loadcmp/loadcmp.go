// Command loadcmp runs the same load against two builds of the stratus server
// and prints the results in Go benchmark format, for benchstat to compare.
// `task load-compare` builds both servers and runs it.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/pflag"
)

// runTimeout bounds one run: starting a server, the load and stopping it.
const runTimeout = 3 * time.Minute

var errInvalidFlags = errors.New("invalid flags")

type (
	config struct {
		base   string
		head   string
		runs   int
		tails  int
		adds   int
		rounds int
	}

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
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil && !errors.Is(err, pflag.ErrHelp) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string, out, progress io.Writer) error {
	cfg, err := parseFlags(args, progress)
	if err != nil {
		return err
	}

	return compare(ctx, cfg, out, progress)
}

func parseFlags(args []string, usage io.Writer) (*config, error) {
	cfg := &config{}
	flags := pflag.NewFlagSet("loadcmp", pflag.ContinueOnError)
	flags.SetOutput(usage)
	flags.StringVar(&cfg.base, "base", "", "server binary to compare against (required)")
	flags.StringVar(&cfg.head, "head", "", "server binary with the change (required)")
	flags.IntVar(&cfg.runs, "runs", 6, "runs per server and scenario; benchstat needs at least 4 to call a difference significant")
	flags.IntVar(&cfg.tails, "tails", 512, "ReadOffset tails open at the same time")
	flags.IntVar(&cfg.adds, "adds", 1000, "batches written in the live scenario, one every 10ms")
	flags.IntVar(&cfg.rounds, "rounds", 30, "reads per tail in the catch-up scenario")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}

	if cfg.base == "" || cfg.head == "" {
		return nil, fmt.Errorf("%w: --base and --head are required", errInvalidFlags)
	}
	if min(cfg.runs, cfg.tails, cfg.adds, cfg.rounds) < 1 {
		return nil, fmt.Errorf("%w: --runs, --tails, --adds and --rounds must be at least 1", errInvalidFlags)
	}

	return cfg, nil
}

// compare runs every scenario against both builds, cfg.runs times each.
func compare(ctx context.Context, cfg *config, out, progress io.Writer) error {
	builds := []build{{name: "base", path: cfg.base}, {name: "head", path: cfg.head}}
	scenarios := []scenario{{name: "Live", run: live}, {name: "CatchUp", run: catchUp}}

	for i := range cfg.runs {
		for _, sc := range scenarios {
			for j := range builds {
				// Alternate which build goes first, so that drift on the machine
				// affects both the same way.
				b := builds[(i+j)%len(builds)]
				_, _ = fmt.Fprintf(progress, "run %d/%d: %s, %s\n", i+1, cfg.runs, sc.name, b.name)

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

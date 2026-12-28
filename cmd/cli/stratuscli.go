package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/charmbracelet/colorprofile"
	"github.com/spf13/pflag"
	"google.golang.org/grpc"

	"github.com/barnowlsnest/stratus/cmd/cli/commands"
	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/cmd/cli/tui"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"

	tea "charm.land/bubbletea/v2"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	opts, globalFlags, err := options.Load()
	if err != nil {
		return fmt.Errorf("failed to load options: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	addr := net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port))
	dialOpts, err := dialOptions(opts)
	if err != nil {
		return err
	}

	client, err := stratusv1.Dial(addr, dialOpts...)
	if err != nil {
		return fmt.Errorf("failed to dial stratus: %w", err)
	}

	defer func() { _ = client.Close() }()

	if opts.IsTUI {
		return runTUI(ctx, client, opts)
	}

	return runOnlyCommands(ctx, globalFlags, client)
}

func dialOptions(opts *options.Options) ([]grpc.DialOption, error) {
	transport := stratusv1.WithInsecure()
	if opts.TLS || opts.TLSCAFile != "" {
		var err error
		transport, err = stratusv1.WithTLS(opts.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load tls credentials: %w", err)
		}
	}

	recvLimit, err := stratusv1.WithMaxRecvMsgSize(opts.MaxRecvMsgSize)
	if err != nil {
		return nil, fmt.Errorf("invalid --max_recv_msg_size %d: %w", opts.MaxRecvMsgSize, err)
	}

	dialOpts := []grpc.DialOption{transport, recvLimit}
	if opts.AuthToken != "" {
		dialOpts = append(dialOpts, stratusv1.WithToken(opts.AuthToken))
	}

	return dialOpts, nil
}

func runTUI(ctx context.Context, client *stratusv1.Client, opts *options.Options) error {
	p := tea.NewProgram(
		tui.NewModel(ctx, client, opts),
		tea.WithContext(ctx),
		tea.WithColorProfile(colorprofile.ANSI256),
	)

	_, err := p.Run()
	if err != nil {
		return fmt.Errorf("failed to run TUI mode: %w", err)
	}

	return nil
}

func runOnlyCommands(ctx context.Context, globalFlags *pflag.FlagSet, client *stratusv1.Client) error {
	rootCmd := commands.NewRoot(globalFlags)

	infoCmd, err := commands.NewInfo(client)
	if err != nil {
		return fmt.Errorf("failed to create info command: %w", err)
	}

	rootCmd.AddCommand(infoCmd)

	reconcileCmd, err := commands.NewReconcileCache(client)
	if err != nil {
		return fmt.Errorf("failed to create reconcile command: %w", err)
	}

	rootCmd.AddCommand(reconcileCmd)

	addCmd, err := commands.NewAdd(client)
	if err != nil {
		return fmt.Errorf("failed to create add command: %w", err)
	}

	rootCmd.AddCommand(addCmd)

	deleteCmd, err := commands.NewDelete(client)
	if err != nil {
		return fmt.Errorf("failed to create delete command: %w", err)
	}

	rootCmd.AddCommand(deleteCmd)

	getCmd, err := commands.NewGet(client)
	if err != nil {
		return fmt.Errorf("failed to create get command: %w", err)
	}

	rootCmd.AddCommand(getCmd)

	findCmd, err := commands.NewFind(client)
	if err != nil {
		return fmt.Errorf("failed to create find command: %w", err)
	}

	rootCmd.AddCommand(findCmd)

	offsetCmd, err := commands.NewOffset(client)
	if err != nil {
		return fmt.Errorf("failed to create offset command: %w", err)
	}

	rootCmd.AddCommand(offsetCmd)

	addFile, err := commands.NewAddFile(client)
	if err != nil {
		return fmt.Errorf("failed to create addfile command: %w", err)
	}

	rootCmd.AddCommand(addFile)

	groupCmd, err := commands.NewGroup(client)
	if err != nil {
		return fmt.Errorf("failed to create group command: %w", err)
	}

	rootCmd.AddCommand(groupCmd, commands.NewTopics(client))

	if err := rootCmd.ExecuteContext(ctx); err != nil {
		return fmt.Errorf("failed to execute command: %w", err)
	}

	return nil
}

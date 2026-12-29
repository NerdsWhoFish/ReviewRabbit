package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os/exec"
	"runtime"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/cli"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/config"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/review"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/telemetry"
	urfavecli "github.com/urfave/cli/v3"
)

func inboxOrigin(address, port string) string {
	if address == "0.0.0.0" {
		address = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(address, port)
}

func inboxLink(listen config.Listen, session, review string) string {
	link := inboxOrigin(listen.Address, listen.Port) + "/"
	if session == "" {
		// Older brokers return null from session/start.
		return link
	}
	params := url.Values{"session": {session}}
	if review != "" {
		params.Set("review", review)
	}
	return link + "#" + params.Encode()
}

func openBrowser(ctx context.Context, link string) error {
	switch runtime.GOOS {
	case "darwin":
		return exec.CommandContext(ctx, "/usr/bin/open", link).Run()
	case "linux":
		return exec.CommandContext(ctx, "/usr/bin/xdg-open", link).Run()
	default:
		return errors.New("no browser launcher for this platform")
	}
}

func agentOpenCommand(open func(context.Context, string) error) *urfavecli.Command {
	return &urfavecli.Command{
		Name: "open", Usage: "Open this session's Inbox in the local browser on request",
		Flags: append(agentIdentityFlags(), &urfavecli.BoolFlag{Name: "print-url", Usage: "Print the link without opening a browser"}),
		Action: func(ctx context.Context, cmd *urfavecli.Command) error {
			if cmd.Args().Len() != 0 {
				return errors.New("agent open does not accept arguments")
			}
			cfg, err := cli.LoadConfig(cmd)
			if err != nil {
				return err
			}
			if cfg.Listen.Port == "0" {
				return errors.New("the Inbox uses a dynamic port, use the URL in the server startup log")
			}
			token, err := requestToken(ctx, cfg, cmd)
			if err != nil {
				return err
			}
			var result struct {
				SessionID string `json:"sessionId"`
			}
			if err := newAgentClient(cfg.Agent.Socket, token).send(ctx, "session/start", struct{}{}, &result); err != nil {
				return err
			}
			link := inboxLink(cfg.Listen, result.SessionID, "")
			if _, err := fmt.Fprintln(cmd.Root().Writer, link); err != nil || cmd.Bool("print-url") {
				return err
			}
			logger := slog.New(slog.NewJSONHandler(cmd.Root().ErrWriter, nil))
			diagnostics, err := telemetry.New(ctx, logger, cfg.Telemetry.Endpoint)
			if err != nil {
				return err
			}
			defer shutdownTelemetry(diagnostics, logger)
			err = review.LaunchInbox(ctx, diagnostics.Logger(), diagnostics.Tracer(), func(ctx context.Context) error {
				return open(ctx, link)
			})
			if err != nil {
				return errors.New("could not open the browser, use the printed Inbox link")
			}
			return nil
		},
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/cli"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/review"
	urfavecli "github.com/urfave/cli/v3"
)

func agentReviewChangeCommand() *urfavecli.Command {
	return &urfavecli.Command{
		Name: "review-change", Usage: "Request human review of the full local Git change",
		Flags: append(agentIdentityFlags(),
			&urfavecli.StringFlag{Name: "base", Usage: "Local ref or commit to compare against"},
			&urfavecli.StringFlag{Name: "title", Usage: "Review title"}),
		Action: func(ctx context.Context, cmd *urfavecli.Command) error {
			if cmd.Args().Len() != 0 {
				return errors.New("agent review-change accepts --base and --title")
			}
			cfg, err := cli.LoadConfig(cmd)
			if err != nil {
				return err
			}
			token, err := requestToken(ctx, cfg, cmd)
			if err != nil {
				return err
			}
			input := review.LocalChangeRequest{Base: cmd.String("base"), Title: cmd.String("title")}
			var result struct {
				review.LocalChangeStatus
				URL string `json:"url,omitempty"`
			}
			if err := newAgentClient(cfg.Agent.Socket, token).held().withDetails().send(ctx, "local-changes", input, &result); err != nil {
				return err
			}
			if cfg.Listen.Port != "0" {
				result.URL = inboxLink(cfg.Listen, result.SessionID, result.ID)
			}
			return json.NewEncoder(cmd.Root().Writer).Encode(result)
		},
	}
}

func agentChangeStatusCommand() *urfavecli.Command {
	return &urfavecli.Command{
		Name: "change-status", Usage: "Check approval and freshness for a full local change", ArgsUsage: "REVIEW_ID",
		Flags: agentIdentityFlags(),
		Action: func(ctx context.Context, cmd *urfavecli.Command) error {
			path, err := requestPath(cmd, "local-changes/%s/status", true)
			if err != nil {
				return err
			}
			var result review.LocalChangeStatus
			if err := sendSessionUpdate(ctx, cmd, path, struct{}{}, &result); err != nil {
				return err
			}
			return json.NewEncoder(cmd.Root().Writer).Encode(result)
		},
	}
}

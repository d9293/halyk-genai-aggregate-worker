// halyk-genai-aggregate-worker: prepares the yearly credit turnovers of all
// clients between banks for the Sankey diagram. It runs on its own schedule
// (catch-up every WORKER_INTERVAL) and executes rebuild requests that the API
// app writes to aggregation_command. See docs/backend-tech-spec.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/app"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/config"
)

func main() {
	configFile := flag.String("config_file", "", "path to the env config file, e.g. dev.env (required)")
	flag.Parse()
	if *configFile == "" {
		fmt.Fprintln(os.Stderr, "--config_file is required, e.g. go run . --config_file dev.env")
		os.Exit(2)
	}
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments %v: the worker takes only --config_file\n", flag.Args())
		os.Exit(2)
	}

	cfg, err := config.Load(*configFile)
	if err != nil {
		slog.Error("load config", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := app.Run(ctx, cfg); err != nil {
		slog.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"kakaosync/internal/agent"
)

func main() {
	var (
		serverURL     = flag.String("server", os.Getenv("KAKAOSYNC_SERVER_URL"), "kakaomcp ingest URL (e.g. http://127.0.0.1:8787 or http://100.x.y.z:8787)")
		ingestToken   = flag.String("token", os.Getenv("KAKAOSYNC_INGEST_TOKEN"), "Bearer token matching kakaomcp --ingest-token")
		kakaocliBin   = flag.String("kakaocli", envOr("KAKAOCLI_BIN", "kakaocli"), "Path to kakaocli binary")
		pollInterval  = flag.Duration("poll-interval", 2*time.Second, "Poll interval passed to kakaocli sync")
		chatsInterval = flag.Duration("chats-interval", 5*time.Minute, "Interval for syncing chat metadata")
		batchSize     = flag.Int("batch-size", 50, "Maximum messages per POST batch")
		flushInterval = flag.Duration("flush-interval", 500*time.Millisecond, "Maximum wait before flushing buffered messages")
		chatLimit     = flag.Int("chat-limit", 200, "Maximum chats to fetch from kakaocli chats")
		backfill      = flag.Bool("backfill", false, "When server max_log_id is 0, backfill from log_id 1")
	)
	flag.Parse()

	if strings.TrimSpace(*serverURL) == "" {
		log.Fatal("--server or KAKAOSYNC_SERVER_URL is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	r := agent.New(agent.Config{
		ServerURL:     *serverURL,
		IngestToken:   *ingestToken,
		KakaoCLIBin:   *kakaocliBin,
		PollInterval:  *pollInterval,
		ChatsInterval: *chatsInterval,
		BatchSize:     *batchSize,
		FlushInterval: *flushInterval,
		ChatLimit:     *chatLimit,
		Backfill:      *backfill,
	})
	if err := r.Run(ctx); err != nil {
		log.Fatalf("kakaosync exited: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

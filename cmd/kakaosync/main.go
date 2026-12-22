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
		batchSize     = flag.Int("batch-size", 200, "Maximum messages per POST batch")
		flushInterval = flag.Duration("flush-interval", 500*time.Millisecond, "Maximum wait before flushing buffered messages")
		chatLimit     = flag.Int("chat-limit", 5000, "Maximum chats to fetch from kakaocli chats")
		overlap       = flag.Duration("overlap", 7*24*time.Hour, "How far before the server's last message to resend on start, to catch late or changed messages")
		backfill      = flag.Bool("backfill", false, "Send the whole local history when the server is empty")
		resync        = flag.Bool("resync", false, "Send the whole local history once, repairing missing or outdated messages, then exit")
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
		Overlap:       *overlap,
		Backfill:      *backfill,
	})
	if *resync {
		if err := r.Resync(ctx); err != nil {
			log.Fatalf("resync failed: %v", err)
		}
		return
	}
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

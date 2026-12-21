package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"kakaosync/internal/model"
)

// Config configures the kakaosync source agent daemon.
type Config struct {
	ServerURL     string        // e.g. http://127.0.0.1:8787 or http://host.tailnet.ts.net:8787
	IngestToken   string        // Bearer token matching kakaomcp --ingest-token
	KakaoCLIBin   string        // Path to kakaocli binary (default "kakaocli")
	PollInterval  time.Duration // Passed to `kakaocli sync --interval`
	ChatsInterval time.Duration // How often to sync chat display names
	BatchSize     int           // Max messages per POST
	FlushInterval time.Duration // Max wait before flushing buffered messages
	ChatLimit     int           // Limit passed to `kakaocli chats --limit`
	Backfill      bool          // If server max_log_id == 0, start from log_id 1
	Logger        *log.Logger
	HTTPClient    *http.Client
}

// Runner tails `kakaocli sync --follow` and pushes chats and messages reliably
// to the kakaomcp ingest server.
type Runner struct {
	cfg    Config
	client *http.Client
	log    *log.Logger
}

// New creates a Runner with sensible defaults.
func New(cfg Config) *Runner {
	if cfg.KakaoCLIBin == "" {
		cfg.KakaoCLIBin = "kakaocli"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	if cfg.ChatsInterval <= 0 {
		cfg.ChatsInterval = 5 * time.Minute
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 50
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 500 * time.Millisecond
	}
	if cfg.ChatLimit <= 0 {
		cfg.ChatLimit = 200
	}
	cfg.ServerURL = strings.TrimRight(cfg.ServerURL, "/")

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	return &Runner{cfg: cfg, client: client, log: logger}
}

// Run starts chat metadata sync and the message tailing loop until ctx is canceled.
func (r *Runner) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.runChatSyncLoop(ctx)
	}()

	err := r.runMessageLoop(ctx)
	wg.Wait()
	return err
}

func (r *Runner) runChatSyncLoop(ctx context.Context) {
	if err := r.syncChatsOnce(ctx); err != nil && ctx.Err() == nil {
		r.log.Printf("chats sync warning: %v", err)
	}
	ticker := time.NewTicker(r.cfg.ChatsInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.syncChatsOnce(ctx); err != nil && ctx.Err() == nil {
				r.log.Printf("chats sync warning: %v", err)
			}
		}
	}
}

func (r *Runner) syncChatsOnce(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, r.cfg.KakaoCLIBin, "chats", "--json", "--limit", strconv.Itoa(r.cfg.ChatLimit))
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("kakaocli chats: %w", err)
	}
	var chats []model.Chat
	if err := json.Unmarshal(out, &chats); err != nil {
		return fmt.Errorf("decode chats: %w", err)
	}
	if len(chats) == 0 {
		return nil
	}
	if err := r.postJSON(ctx, "/ingest/chats", chats); err != nil {
		return err
	}
	r.log.Printf("synced %d chats", len(chats))
	return nil
}

func (r *Runner) runMessageLoop(ctx context.Context) error {
	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		cursor, err := r.fetchCursor(ctx)
		if err != nil {
			r.log.Printf("fetch cursor failed (%v); retrying in %s", err, backoff)
			if !sleepCtx(ctx, backoff) {
				return nil
			}
			backoff = min(backoff*2, 60*time.Second)
			continue
		}
		backoff = 2 * time.Second

		startLogID := cursor.MaxLogID
		if startLogID == 0 && r.cfg.Backfill {
			startLogID = 1
		}
		r.log.Printf("starting kakaocli sync from log_id=%d (backfill=%v)", startLogID, r.cfg.Backfill)
		if err := r.tailOnce(ctx, startLogID); err != nil && ctx.Err() == nil {
			r.log.Printf("sync stream exited (%v); restarting in %s", err, backoff)
			if !sleepCtx(ctx, backoff) {
				return nil
			}
		}
	}
}

func (r *Runner) tailOnce(ctx context.Context, startLogID int64) error {
	args := []string{"sync", "--follow", "--interval", strconv.FormatFloat(r.cfg.PollInterval.Seconds(), 'f', -1, 64)}
	if startLogID > 0 {
		args = append(args, "--since-log-id", strconv.FormatInt(startLogID, 10))
	}

	cmd := exec.CommandContext(ctx, r.cfg.KakaoCLIBin, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start kakaocli sync: %w", err)
	}

	msgCh := make(chan model.Message, r.cfg.BatchSize*2)
	scanErrCh := make(chan error, 1)
	go func() {
		defer close(msgCh)
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 || line[0] != '{' {
				continue
			}
			var m model.Message
			if err := json.Unmarshal(line, &m); err != nil {
				r.log.Printf("skip invalid NDJSON line: %v", err)
				continue
			}
			if m.LogID <= 0 || m.LogID == math.MaxInt64 {
				continue
			}
			select {
			case msgCh <- m:
			case <-ctx.Done():
				return
			}
		}
		scanErrCh <- sc.Err()
	}()

	flushTimer := time.NewTimer(r.cfg.FlushInterval)
	defer flushTimer.Stop()
	var buf []model.Message

	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		batch := make([]model.Message, len(buf))
		copy(batch, buf)
		if err := r.pushMessagesWithRetry(ctx, batch); err != nil {
			return err
		}
		r.log.Printf("pushed %d messages (up to log_id=%d)", len(batch), batch[len(batch)-1].LogID)
		buf = buf[:0]
		return nil
	}

	loop := true
	for loop {
		select {
		case <-ctx.Done():
			_ = flush()
			_ = cmd.Wait()
			return nil
		case m, ok := <-msgCh:
			if !ok {
				loop = false
				break
			}
			buf = append(buf, m)
			if len(buf) >= r.cfg.BatchSize {
				if err := flush(); err != nil {
					_ = cmd.Wait()
					return err
				}
				resetTimer(flushTimer, r.cfg.FlushInterval)
			}
		case <-flushTimer.C:
			if err := flush(); err != nil {
				_ = cmd.Wait()
				return err
			}
			resetTimer(flushTimer, r.cfg.FlushInterval)
		}
	}

	if err := flush(); err != nil {
		_ = cmd.Wait()
		return err
	}
	waitErr := cmd.Wait()
	if scanErr := <-scanErrCh; scanErr != nil {
		return scanErr
	}
	return waitErr
}

func (r *Runner) pushMessagesWithRetry(ctx context.Context, batch []model.Message) error {
	backoff := time.Second
	for {
		err := r.postJSON(ctx, "/ingest/messages", batch)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.log.Printf("push %d messages failed (%v); retrying in %s", len(batch), err, backoff)
		if !sleepCtx(ctx, backoff) {
			return ctx.Err()
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (r *Runner) fetchCursor(ctx context.Context) (model.CursorResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.cfg.ServerURL+"/ingest/cursor", nil)
	if err != nil {
		return model.CursorResponse{}, err
	}
	if r.cfg.IngestToken != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.IngestToken)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return model.CursorResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return model.CursorResponse{}, fmt.Errorf("GET /ingest/cursor HTTP %d", resp.StatusCode)
	}
	var cur model.CursorResponse
	if err := json.NewDecoder(resp.Body).Decode(&cur); err != nil {
		return model.CursorResponse{}, err
	}
	return cur, nil
}

func (r *Runner) postJSON(ctx context.Context, path string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.cfg.ServerURL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.cfg.IngestToken != "" {
		req.Header.Set("Authorization", "Bearer "+r.cfg.IngestToken)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return errors.New(fmt.Sprintf("POST %s HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body))))
	}
	return nil
}

func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

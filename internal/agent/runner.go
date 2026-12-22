package agent

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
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
	Overlap       time.Duration // How far before the server's cursor to start; see startLogID
	Backfill      bool          // If the server is empty, send the whole local history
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
		cfg.BatchSize = 200
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 500 * time.Millisecond
	}
	if cfg.ChatLimit <= 0 {
		cfg.ChatLimit = 5000
	}
	if cfg.Overlap <= 0 {
		cfg.Overlap = 7 * 24 * time.Hour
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
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return fmt.Errorf("kakaocli chats: %w: %s", err, bytes.TrimSpace(exit.Stderr))
		}
		return fmt.Errorf("kakaocli chats: %w", err)
	}
	var chats []model.Chat
	if err := json.Unmarshal(out, &chats); err != nil {
		return fmt.Errorf("decode chats: %w", err)
	}
	if err := r.postJSON(ctx, "/ingest/chats", chats, nil); err != nil {
		return err
	}
	r.log.Printf("synced %d chats", len(chats))
	return nil
}

const (
	minBackoff = 2 * time.Second
	maxBackoff = 60 * time.Second
	// A stream that lasted this long was healthy, so its exit starts a new backoff.
	healthyRun = time.Minute
)

func (r *Runner) runMessageLoop(ctx context.Context) error {
	backoff := minBackoff
	for ctx.Err() == nil {
		started := time.Now()
		err := r.followOnce(ctx)
		if ctx.Err() != nil {
			break
		}
		if time.Since(started) >= healthyRun {
			backoff = minBackoff
		}
		// kakaocli never ends on its own, so even a clean exit is abnormal and must wait.
		if err == nil {
			err = errors.New("kakaocli sync exited")
		}
		r.log.Printf("sync stopped (%v); restarting in %s", err, backoff)
		sleepCtx(ctx, backoff)
		backoff = min(backoff*2, maxBackoff)
	}
	return nil
}

func (r *Runner) followOnce(ctx context.Context) error {
	cursor, err := r.fetchCursor(ctx)
	if err != nil {
		return fmt.Errorf("fetch cursor: %w", err)
	}
	args := []string{"sync", "--follow", "--interval", strconv.FormatFloat(r.cfg.PollInterval.Seconds(), 'f', -1, 64)}
	start, ok := r.startLogID(cursor.MaxLogID)
	if ok {
		args = append(args, "--since-log-id", strconv.FormatInt(start, 10))
	}
	r.log.Printf("starting kakaocli sync (server cursor %d, args %q)", cursor.MaxLogID, args)
	_, err = r.stream(ctx, args)
	return err
}

// startLogID returns where to resume. It reaches back before the server's
// cursor because log_id order is not arrival order: after a reconnect KakaoTalk
// can store a chat's newest message before the older ones, and messages can
// change while the agent is down. The server ignores what it already has.
func (r *Runner) startLogID(cursor int64) (int64, bool) {
	if cursor > 0 {
		return max(1, cursor-model.LogIDSpan(r.cfg.Overlap)), true
	}
	return 1, r.cfg.Backfill
}

// Resync sends the whole local history once and returns. Use it to repair an
// existing archive: it adds missing messages and refreshes changed ones.
func (r *Runner) Resync(ctx context.Context) error {
	r.log.Printf("resync: sending the whole local history")
	pushed, err := r.stream(ctx, []string{"sync", "--since-log-id", "1"})
	if err != nil {
		return err
	}
	if pushed.Received == 0 {
		return errors.New("kakaocli printed no messages; resync needs kakaocli 0.6.0 or later")
	}
	if err := r.syncChatsOnce(ctx); err != nil {
		return err
	}
	r.log.Printf("resync: done, server added %d and updated %d of %d messages", pushed.Inserted, pushed.Updated, pushed.Received)
	return ctx.Err()
}

// stream runs kakaocli and pushes the messages it prints until it exits.
func (r *Runner) stream(ctx context.Context, args []string) (total model.IngestMessagesResponse, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := exec.CommandContext(ctx, r.cfg.KakaoCLIBin, args...)
	cmd.WaitDelay = 2 * time.Second
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return total, err
	}
	stderr := &lineLogger{log: r.log, prefix: "kakaocli: "}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return total, fmt.Errorf("start kakaocli sync: %w", err)
	}

	msgCh := make(chan model.Message, r.cfg.BatchSize*2)
	scanErr := make(chan error, 1)
	go func() {
		scanErr <- r.scanMessages(ctx, stdout, msgCh)
		close(msgCh)
	}()

	pushErr := r.pushBatches(ctx, msgCh, &total)
	readErr := error(nil)
	if pushErr == nil {
		readErr = <-scanErr
	}
	if pushErr != nil || readErr != nil {
		// Nobody reads kakaocli's output any more; stop it or Wait blocks forever.
		cancel()
	}
	waitErr := cmd.Wait()
	stderr.flush()
	return total, cmp.Or(pushErr, readErr, waitErr)
}

func (r *Runner) scanMessages(ctx context.Context, stdout io.Reader, out chan<- model.Message) error {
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
		if !model.ValidLogID(m.LogID) {
			continue
		}
		select {
		case out <- m:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return sc.Err()
}

// pushBatches sends messages in batches until in is closed.
func (r *Runner) pushBatches(ctx context.Context, in <-chan model.Message, total *model.IngestMessagesResponse) error {
	var buf []model.Message
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		res, err := r.pushMessagesWithRetry(ctx, buf)
		if err != nil {
			return err
		}
		total.Received += res.Received
		total.Inserted += res.Inserted
		total.Updated += res.Updated
		// The overlap resends mostly known messages; those are not worth a log line.
		if res.Inserted+res.Updated > 0 {
			r.log.Printf("pushed %d messages (%d new, %d updated)", len(buf), res.Inserted, res.Updated)
		}
		buf = buf[:0]
		return nil
	}

	ticker := time.NewTicker(r.cfg.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m, ok := <-in:
			if !ok {
				return flush()
			}
			buf = append(buf, m)
			if len(buf) < r.cfg.BatchSize {
				continue
			}
		case <-ticker.C:
		}
		if err := flush(); err != nil {
			return err
		}
	}
}

// lineLogger is an io.Writer that logs each complete line.
type lineLogger struct {
	log    *log.Logger
	prefix string
	buf    []byte
}

func (l *lineLogger) Write(p []byte) (int, error) {
	l.buf = append(l.buf, p...)
	for {
		i := bytes.IndexByte(l.buf, '\n')
		if i < 0 {
			break
		}
		l.logLine(l.buf[:i])
		l.buf = l.buf[i+1:]
	}
	if len(l.buf) > 8<<10 {
		l.flush()
	}
	return len(p), nil
}

func (l *lineLogger) flush() {
	l.logLine(l.buf)
	l.buf = nil
}

func (l *lineLogger) logLine(line []byte) {
	if line = bytes.TrimSpace(line); len(line) > 0 {
		l.log.Printf("%s%s", l.prefix, line)
	}
}

func (r *Runner) pushMessagesWithRetry(ctx context.Context, batch []model.Message) (res model.IngestMessagesResponse, err error) {
	backoff := time.Second
	for {
		err := r.postJSON(ctx, "/ingest/messages", batch, &res)
		if err == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		r.log.Printf("push %d messages failed (%v); retrying in %s", len(batch), err, backoff)
		if !sleepCtx(ctx, backoff) {
			return res, ctx.Err()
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

func (r *Runner) postJSON(ctx context.Context, path string, payload, out any) error {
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
		return fmt.Errorf("POST %s HTTP %d: %s", path, resp.StatusCode, bytes.TrimSpace(body))
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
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

package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kakaosync/internal/ingest"
	"kakaosync/internal/model"
	"kakaosync/internal/store"
)

func TestRunnerSyncsChatsAndMessagesWithRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	var msgCalls atomic.Int32
	base := ingest.New(st, "tok").Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ingest/messages" && msgCalls.Add(1) == 1 {
			http.Error(w, "temporary outage", http.StatusServiceUnavailable)
			return
		}
		base.ServeHTTP(w, r)
	}))
	defer srv.Close()

	// Create a fake kakaocli script that outputs chats and 2 NDJSON messages then waits.
	tmp := t.TempDir()
	fakeCLI := filepath.Join(tmp, "kakaocli")
	script := `#!/bin/sh
if [ "$1" = "chats" ]; then
  echo '[{"id":50,"type":"DirectChat","display_name":"지영","member_count":2,"unread_count":0,"last_message_at":"2026-12-21T03:00:00Z"}]'
  exit 0
fi
if [ "$1" = "sync" ]; then
  echo '{"type":"message","log_id":2001,"chat_id":50,"sender_id":1,"sender":"지영","text":"테스트 메시지","message_type":1,"timestamp":"2026-12-21T03:00:00Z","is_from_me":false}'
  echo '{"type":"message","log_id":2002,"chat_id":50,"sender_id":2,"sender":"Me","text":"잘 받아집니다","message_type":1,"timestamp":"2026-12-21T03:01:00Z","is_from_me":true}'
  sleep 5
  exit 0
fi
exit 1
`
	if err := os.WriteFile(fakeCLI, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake cli: %v", err)
	}

	r := New(Config{
		ServerURL:     srv.URL,
		IngestToken:   "tok",
		KakaoCLIBin:   fakeCLI,
		FlushInterval: 100 * time.Millisecond,
		ChatsInterval: time.Minute,
		BatchSize:     10,
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Run(ctx)
	}()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := st.Cursor(context.Background())
		if cur.MaxLogID == 2002 && cur.ChatCount == 1 {
			cancel()
			<-done
			var raw []model.Message
			raw, err = st.GetMessages(context.Background(), store.MessageFilter{ChatID: 50, Limit: 10})
			if err != nil || len(raw) != 2 {
				t.Fatalf("expected 2 stored messages, got %+v err=%v", raw, err)
			}
			b, _ := json.Marshal(raw)
			t.Logf("synced ok (retries=%d): %s", msgCalls.Load()-1, b)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatalf("timed out waiting for synced messages (msgCalls=%d)", msgCalls.Load())
}

// startAgent runs an agent against a real ingest server and a fake kakaocli
// whose `sync` subcommand executes syncScript. $DIR is a scratch directory.
func startAgent(t *testing.T, syncScript string, cfg Config) (*store.Store, *Runner, string, *syncBuffer) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "server.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	srv := httptest.NewServer(ingest.New(st, "tok").Handler())
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	script := "#!/bin/sh\nDIR='" + dir + "'\nif [ \"$1\" = chats ]; then echo '[]'; exit 0; fi\necho \"$@\" >> \"$DIR/args\"\n" + syncScript + "\n"
	cfg.KakaoCLIBin = filepath.Join(dir, "kakaocli")
	if err := os.WriteFile(cfg.KakaoCLIBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	logs := &syncBuffer{}
	cfg.ServerURL, cfg.IngestToken, cfg.Logger = srv.URL, "tok", log.New(logs, "", 0)
	return st, New(cfg), dir, logs
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestCleanExitBacksOffAndStderrIsLogged(t *testing.T) {
	_, r, dir, logs := startAgent(t, `echo "Error: database not found" >&2; exit 0`, Config{})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := r.Run(ctx); err != nil {
		t.Fatal(err)
	}
	args, _ := os.ReadFile(filepath.Join(dir, "args"))
	if runs := bytes.Count(args, []byte("\n")); runs != 1 {
		t.Fatalf("kakaocli ran %d times within the backoff, want 1", runs)
	}
	if !strings.Contains(logs.String(), "kakaocli: Error: database not found") {
		t.Fatalf("stderr missing from the log:\n%s", logs)
	}
}

func TestResumeReachesBackBeforeTheCursor(t *testing.T) {
	_, r, _, _ := startAgent(t, "", Config{Overlap: time.Hour})
	const cursor = 4001057806013945858
	if got, ok := r.startLogID(cursor); !ok || got != cursor-3600*1000<<23 {
		t.Fatalf("got %d, %v", got, ok)
	}
	if got, ok := r.startLogID(5); !ok || got != 1 {
		t.Fatalf("small cursor: got %d, %v", got, ok)
	}
	if _, ok := r.startLogID(0); ok {
		t.Fatal("an empty server must not trigger a backfill unless asked")
	}
	r.cfg.Backfill = true
	if got, ok := r.startLogID(0); !ok || got != 1 {
		t.Fatalf("backfill: got %d, %v", got, ok)
	}
}

func TestResyncRepairsTheArchive(t *testing.T) {
	line := func(id int, sender string) string {
		return fmt.Sprintf(`echo '{"log_id":%d,"chat_id":1,"sender_id":2,"sender":"%s","text":"t","message_type":1,"timestamp":"2026-12-22T00:00:00Z"}'`, id, sender)
	}
	st, r, dir, _ := startAgent(t, line(10, "이름")+"\n"+line(20, "이름"), Config{})
	if _, err := st.UpsertMessages(t.Context(), []model.Message{
		{LogID: 10, ChatID: 1, SenderID: 2, Text: "t", MessageType: 1, Timestamp: "2026-12-22T00:00:00Z"},
		{LogID: 30, ChatID: 1, SenderID: 2, Text: "t", MessageType: 1, Timestamp: "2026-12-22T00:00:00Z"},
	}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := r.Resync(t.Context()); err != nil {
		t.Fatal(err)
	}
	got, err := st.GetMessages(t.Context(), store.MessageFilter{})
	if err != nil || len(got) != 3 || got[0].Sender != "이름" || got[1].LogID != 20 {
		t.Fatalf("got %+v err=%v", got, err)
	}
	if args, _ := os.ReadFile(filepath.Join(dir, "args")); string(args) != "sync --since-log-id 1\n" {
		t.Fatalf("unexpected kakaocli call: %s", args)
	}
}

func TestResyncFailsWhenKakaocliFails(t *testing.T) {
	for name, script := range map[string]string{
		"exit code": "exit 3",
		"no output": `echo '{"status":"ready","max_log_id":5}'`,
	} {
		_, r, _, _ := startAgent(t, script, Config{})
		if err := r.Resync(t.Context()); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestOversizedLineDoesNotHangTheStream(t *testing.T) {
	// kakaocli keeps running and writing after the scanner has given up.
	_, r, _, _ := startAgent(t, `head -c 5000000 /dev/zero | tr '\0' x; while :; do echo x; done`, Config{})
	done := make(chan error, 1)
	go func() { done <- r.followOnce(t.Context()) }()
	select {
	case err := <-done:
		if !errors.Is(err, bufio.ErrTooLong) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("stream hung")
	}
}

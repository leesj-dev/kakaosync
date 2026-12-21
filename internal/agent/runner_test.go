package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

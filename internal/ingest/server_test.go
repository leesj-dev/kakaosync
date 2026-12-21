package ingest

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"kakaosync/internal/store"
)

func TestIngestAuthAndEndpoints(t *testing.T) {
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	h := New(st, "secret-token").Handler()

	// healthz open
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz got %d", rec.Code)
	}

	// cursor requires token
	req = httptest.NewRequest(http.MethodGet, "/ingest/cursor", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("cursor without token got %d, want 401", rec.Code)
	}

	// chats upsert (raw array)
	req = httptest.NewRequest(http.MethodPost, "/ingest/chats", bytes.NewBufferString(`[{"id":42,"type":"DirectChat","display_name":"철수","member_count":2,"unread_count":0,"last_message_at":"2026-12-21T03:00:00Z"}]`))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("chats got %d: %s", rec.Code, rec.Body.String())
	}

	// messages upsert (raw array compatible with kakaocli webhook)
	req = httptest.NewRequest(http.MethodPost, "/ingest/messages", bytes.NewBufferString(`[{"log_id":1001,"chat_id":42,"sender_id":9,"sender":"철수","text":"안녕하세요 반갑습니다","message_type":1,"timestamp":"2026-12-21T03:00:00Z","is_from_me":false}]`))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("messages got %d: %s", rec.Code, rec.Body.String())
	}

	// cursor reflects inserted max_log_id
	req = httptest.NewRequest(http.MethodGet, "/ingest/cursor", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"max_log_id":1001`)) {
		t.Fatalf("unexpected cursor response %d: %s", rec.Code, rec.Body.String())
	}
}

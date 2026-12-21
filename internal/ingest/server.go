package ingest

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"kakaosync/internal/model"
	"kakaosync/internal/store"
)

const maxBodyBytes = 16 << 20 // 16 MiB

// Server handles private ingest HTTP requests from the kakaosync source agent.
type Server struct {
	store *store.Store
	token string
	now   func() time.Time
}

// New creates a new ingest HTTP server protected by a shared bearer token.
func New(st *store.Store, token string) *Server {
	return &Server{
		store: st,
		token: token,
		now:   time.Now,
	}
}

// Handler returns the http.Handler for the private ingest listener.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /ingest/cursor", s.requireToken(s.handleCursor))
	mux.HandleFunc("POST /ingest/messages", s.requireToken(s.handleMessages))
	mux.HandleFunc("POST /ingest/chats", s.requireToken(s.handleChats))
	return mux
}

func (s *Server) requireToken(next http.HandlerFunc) http.HandlerFunc {
	want := []byte("Bearer " + s.token)
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" {
			got := []byte(r.Header.Get("Authorization"))
			if subtle.ConstantTimeCompare(got, want) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleCursor(w http.ResponseWriter, r *http.Request) {
	cur, err := s.store.Cursor(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, cur)
}

func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty body"})
		return
	}

	var msgs []model.Message
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &msgs); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid messages array"})
			return
		}
	} else {
		var envelope struct {
			Messages []model.Message `json:"messages"`
		}
		if err := json.Unmarshal(trimmed, &envelope); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid messages payload"})
			return
		}
		msgs = envelope.Messages
	}

	inserted, maxID, err := s.store.UpsertMessages(r.Context(), msgs, s.now())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, model.IngestMessagesResponse{
		Received: len(msgs),
		Inserted: inserted,
		MaxLogID: maxID,
	})
}

func (s *Server) handleChats(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty body"})
		return
	}

	var chats []model.Chat
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &chats); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid chats array"})
			return
		}
	} else {
		var envelope struct {
			Chats []model.Chat `json:"chats"`
		}
		if err := json.Unmarshal(trimmed, &envelope); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid chats payload"})
			return
		}
		chats = envelope.Chats
	}

	upserted, err := s.store.UpsertChats(r.Context(), chats, s.now())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, model.IngestChatsResponse{Upserted: upserted})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ParseBearer extracts the token from an "Authorization: Bearer ..." header.
func ParseBearer(header string) string {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(header[len(prefix):])
}

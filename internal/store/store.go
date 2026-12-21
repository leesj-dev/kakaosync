package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"kakaosync/internal/model"

	_ "modernc.org/sqlite"
)

// Store wraps the SQLite database used for KakaoTalk message storage, FTS5
// search, and OAuth token/client persistence.
type Store struct {
	db *sql.DB
}

// Open opens (or creates) the SQLite database at path and applies schema migrations.
// Use ":memory:" for ephemeral test databases.
func Open(path string) (*Store, error) {
	dsn := path
	if path != ":memory:" {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		dsn = path + sep + "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	if path == ":memory:" {
		db.SetMaxOpenConns(1)
	} else {
		db.SetMaxOpenConns(4)
	}

	s := &Store{db: db}
	if err := s.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate sqlite: %w", err)
	}
	return s, nil
}

// Close closes the underlying database connection pool.
func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) migrate(ctx context.Context) error {
	const schema = `
CREATE TABLE IF NOT EXISTS chats (
	id INTEGER PRIMARY KEY,
	type TEXT NOT NULL DEFAULT '',
	display_name TEXT NOT NULL DEFAULT '',
	member_count INTEGER NOT NULL DEFAULT 0,
	unread_count INTEGER NOT NULL DEFAULT 0,
	last_message_at TEXT NOT NULL DEFAULT '',
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
	log_id INTEGER PRIMARY KEY,
	chat_id INTEGER NOT NULL,
	chat_name TEXT NOT NULL DEFAULT '',
	sender_id INTEGER NOT NULL DEFAULT 0,
	sender TEXT NOT NULL DEFAULT '',
	text TEXT NOT NULL DEFAULT '',
	message_type INTEGER NOT NULL DEFAULT 1,
	timestamp TEXT NOT NULL,
	is_from_me INTEGER NOT NULL DEFAULT 0,
	ingested_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_chat_log ON messages(chat_id, log_id DESC);
CREATE INDEX IF NOT EXISTS idx_messages_timestamp ON messages(timestamp DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
	text,
	content='messages',
	content_rowid='log_id',
	tokenize='trigram'
);

CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages WHEN new.text != '' BEGIN
	INSERT INTO messages_fts(rowid, text) VALUES (new.log_id, new.text);
END;

CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages WHEN old.text != '' BEGIN
	INSERT INTO messages_fts(messages_fts, rowid, text) VALUES ('delete', old.log_id, old.text);
END;

CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE OF text ON messages BEGIN
	INSERT INTO messages_fts(messages_fts, rowid, text)
		SELECT 'delete', old.log_id, old.text WHERE old.text != '';
	INSERT INTO messages_fts(rowid, text)
		SELECT new.log_id, new.text WHERE new.text != '';
END;

CREATE TABLE IF NOT EXISTS meta (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oauth_clients (
	client_id TEXT PRIMARY KEY,
	client_name TEXT NOT NULL DEFAULT '',
	redirect_uris TEXT NOT NULL,
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS oauth_auth_requests (
	state_hash TEXT PRIMARY KEY,
	client_id TEXT NOT NULL,
	redirect_uri TEXT NOT NULL,
	client_state TEXT NOT NULL DEFAULT '',
	code_challenge TEXT NOT NULL,
	code_challenge_method TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	nonce_hash TEXT NOT NULL DEFAULT '',
	resource TEXT NOT NULL DEFAULT '',
	expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS oauth_auth_codes (
	code_hash TEXT PRIMARY KEY,
	client_id TEXT NOT NULL,
	redirect_uri TEXT NOT NULL,
	code_challenge TEXT NOT NULL,
	code_challenge_method TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	email TEXT NOT NULL,
	subject TEXT NOT NULL DEFAULT '',
	resource TEXT NOT NULL DEFAULT '',
	expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS oauth_tokens (
	token_hash TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	client_id TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	email TEXT NOT NULL,
	subject TEXT NOT NULL DEFAULT '',
	resource TEXT NOT NULL DEFAULT '',
	expires_at INTEGER NOT NULL,
	created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_oauth_tokens_expires ON oauth_tokens(expires_at);
`
	_, err := s.db.ExecContext(ctx, schema)
	return err
}

// UpsertMessages inserts a batch of messages idempotently keyed by log_id.
// Returns the number of newly inserted rows and the current max log_id.
func (s *Store) UpsertMessages(ctx context.Context, msgs []model.Message, now time.Time) (int, int64, error) {
	if len(msgs) == 0 {
		cur, err := s.Cursor(ctx)
		if err != nil {
			return 0, 0, err
		}
		return 0, cur.MaxLogID, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT OR IGNORE INTO messages
			(log_id, chat_id, chat_name, sender_id, sender, text, message_type, timestamp, is_from_me, ingested_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = stmt.Close() }()

	nowStr := now.UTC().Format(time.RFC3339)
	inserted := 0
	for _, m := range msgs {
		if m.LogID <= 0 {
			continue
		}
		isMe := 0
		if m.IsFromMe {
			isMe = 1
		}
		res, err := stmt.ExecContext(ctx,
			m.LogID, m.ChatID, m.ChatName, m.SenderID, m.Sender,
			m.Text, m.MessageType, m.Timestamp, isMe, nowStr,
		)
		if err != nil {
			return 0, 0, fmt.Errorf("insert message %d: %w", m.LogID, err)
		}
		if n, err := res.RowsAffected(); err == nil && n > 0 {
			inserted++
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO meta(key, value) VALUES('last_synced_at', ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, nowStr); err != nil {
		return 0, 0, err
	}

	var maxID int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(log_id), 0) FROM messages`).Scan(&maxID); err != nil {
		return 0, 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return inserted, maxID, nil
}

// UpsertChats inserts or updates chat metadata.
func (s *Store) UpsertChats(ctx context.Context, chats []model.Chat, now time.Time) (int, error) {
	if len(chats) == 0 {
		return 0, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO chats (id, type, display_name, member_count, unread_count, last_message_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			type = excluded.type,
			display_name = CASE WHEN excluded.display_name != '' THEN excluded.display_name ELSE chats.display_name END,
			member_count = excluded.member_count,
			unread_count = excluded.unread_count,
			last_message_at = CASE WHEN excluded.last_message_at != '' THEN excluded.last_message_at ELSE chats.last_message_at END,
			updated_at = excluded.updated_at
	`)
	if err != nil {
		return 0, err
	}
	defer func() { _ = stmt.Close() }()

	nowStr := now.UTC().Format(time.RFC3339)
	count := 0
	for _, c := range chats {
		if c.ID <= 0 {
			continue
		}
		if _, err := stmt.ExecContext(ctx,
			c.ID, c.Type, c.DisplayName, c.MemberCount, c.UnreadCount, c.LastMessageAt, nowStr,
		); err != nil {
			return 0, fmt.Errorf("upsert chat %d: %w", c.ID, err)
		}
		count++
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return count, nil
}

// Cursor returns the current high-water mark and archive counts.
func (s *Store) Cursor(ctx context.Context) (model.CursorResponse, error) {
	var out model.CursorResponse
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(log_id), 0), COUNT(*) FROM messages`).Scan(&out.MaxLogID, &out.MessageCount); err != nil {
		return out, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats`).Scan(&out.ChatCount); err != nil {
		return out, err
	}
	_ = s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = 'last_synced_at'`).Scan(&out.LastSyncedAt)
	return out, nil
}

// SyncStatus returns detailed sync health stats for MCP tools.
func (s *Store) SyncStatus(ctx context.Context) (model.SyncStatus, error) {
	cur, err := s.Cursor(ctx)
	if err != nil {
		return model.SyncStatus{}, err
	}
	out := model.SyncStatus{
		MaxLogID:     cur.MaxLogID,
		MessageCount: cur.MessageCount,
		ChatCount:    cur.ChatCount,
		LastSyncedAt: cur.LastSyncedAt,
	}
	_ = s.db.QueryRowContext(ctx, `SELECT COALESCE(MIN(timestamp), ''), COALESCE(MAX(timestamp), '') FROM messages`).Scan(&out.OldestAt, &out.NewestAt)
	return out, nil
}

// ListChats returns chats ordered by most recent message activity, optionally filtered by substring.
func (s *Store) ListChats(ctx context.Context, query string, limit int) ([]model.Chat, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	query = strings.TrimSpace(query)

	var rows *sql.Rows
	var err error
	if query == "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, type, display_name, member_count, unread_count, last_message_at
			FROM chats
			ORDER BY last_message_at DESC, id DESC
			LIMIT ?
		`, limit)
	} else {
		pattern := "%" + escapeLike(query) + "%"
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, type, display_name, member_count, unread_count, last_message_at
			FROM chats
			WHERE display_name LIKE ? ESCAPE '\'
			ORDER BY last_message_at DESC, id DESC
			LIMIT ?
		`, pattern, limit)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	chats := make([]model.Chat, 0)
	for rows.Next() {
		var c model.Chat
		if err := rows.Scan(&c.ID, &c.Type, &c.DisplayName, &c.MemberCount, &c.UnreadCount, &c.LastMessageAt); err != nil {
			return nil, err
		}
		chats = append(chats, c)
	}
	return chats, rows.Err()
}

// MessageFilter controls GetMessages queries.
type MessageFilter struct {
	ChatID      int64
	BeforeLogID int64
	Since       string // RFC3339 lower bound on timestamp
	Until       string // RFC3339 upper bound on timestamp
	Limit       int
}

// GetMessages returns messages in chronological order (oldest first) for a chat or globally.
func (s *Store) GetMessages(ctx context.Context, f MessageFilter) ([]model.Message, error) {
	if f.Limit <= 0 || f.Limit > 200 {
		f.Limit = 50
	}

	var conds []string
	var args []any
	if f.ChatID > 0 {
		conds = append(conds, "m.chat_id = ?")
		args = append(args, f.ChatID)
	}
	if f.BeforeLogID > 0 {
		conds = append(conds, "m.log_id < ?")
		args = append(args, f.BeforeLogID)
	}
	if f.Since != "" {
		conds = append(conds, "m.timestamp >= ?")
		args = append(args, f.Since)
	}
	if f.Until != "" {
		conds = append(conds, "m.timestamp <= ?")
		args = append(args, f.Until)
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, f.Limit)

	q := fmt.Sprintf(`
		SELECT log_id, chat_id, chat_name, sender_id, sender, text, message_type, timestamp, is_from_me
		FROM (
			SELECT m.log_id, m.chat_id,
			       COALESCE(NULLIF(c.display_name, ''), m.chat_name) AS chat_name,
			       m.sender_id, m.sender, m.text, m.message_type, m.timestamp, m.is_from_me
			FROM messages m
			LEFT JOIN chats c ON c.id = m.chat_id
			%s
			ORDER BY m.log_id DESC
			LIMIT ?
		)
		ORDER BY log_id ASC
	`, where)

	return s.scanMessages(ctx, q, args...)
}

// SearchFilter controls SearchMessages queries.
type SearchFilter struct {
	Query  string
	ChatID int64
	Since  string
	Until  string
	Limit  int
}

// SearchMessages performs full-text search across archived messages.
// Queries with >= 3 runes use the FTS5 trigram index; shorter queries (common in
// Korean 2-syllable nouns) fall back to LIKE substring matching.
func (s *Store) SearchMessages(ctx context.Context, f SearchFilter) ([]model.Message, error) {
	qText := strings.TrimSpace(f.Query)
	if qText == "" {
		return nil, errors.New("search query must not be empty")
	}
	if f.Limit <= 0 || f.Limit > 100 {
		f.Limit = 30
	}

	var conds []string
	var args []any
	useFTS := utf8.RuneCountInString(qText) >= 3

	var q string
	if useFTS {
		conds = append(conds, "messages_fts MATCH ?")
		args = append(args, quoteFTSPhrase(qText))
	} else {
		conds = append(conds, "m.text LIKE ? ESCAPE '\\'")
		args = append(args, "%"+escapeLike(qText)+"%")
	}
	if f.ChatID > 0 {
		conds = append(conds, "m.chat_id = ?")
		args = append(args, f.ChatID)
	}
	if f.Since != "" {
		conds = append(conds, "m.timestamp >= ?")
		args = append(args, f.Since)
	}
	if f.Until != "" {
		conds = append(conds, "m.timestamp <= ?")
		args = append(args, f.Until)
	}
	args = append(args, f.Limit)

	if useFTS {
		q = fmt.Sprintf(`
			SELECT m.log_id, m.chat_id,
			       COALESCE(NULLIF(c.display_name, ''), m.chat_name) AS chat_name,
			       m.sender_id, m.sender, m.text, m.message_type, m.timestamp, m.is_from_me
			FROM messages_fts
			JOIN messages m ON m.log_id = messages_fts.rowid
			LEFT JOIN chats c ON c.id = m.chat_id
			WHERE %s
			ORDER BY m.log_id DESC
			LIMIT ?
		`, strings.Join(conds, " AND "))
	} else {
		q = fmt.Sprintf(`
			SELECT m.log_id, m.chat_id,
			       COALESCE(NULLIF(c.display_name, ''), m.chat_name) AS chat_name,
			       m.sender_id, m.sender, m.text, m.message_type, m.timestamp, m.is_from_me
			FROM messages m
			LEFT JOIN chats c ON c.id = m.chat_id
			WHERE %s
			ORDER BY m.log_id DESC
			LIMIT ?
		`, strings.Join(conds, " AND "))
	}
	return s.scanMessages(ctx, q, args...)
}

func (s *Store) scanMessages(ctx context.Context, q string, args ...any) ([]model.Message, error) {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	msgs := make([]model.Message, 0)
	for rows.Next() {
		var m model.Message
		var isMe int
		if err := rows.Scan(&m.LogID, &m.ChatID, &m.ChatName, &m.SenderID, &m.Sender, &m.Text, &m.MessageType, &m.Timestamp, &isMe); err != nil {
			return nil, err
		}
		m.IsFromMe = isMe != 0
		msgs = append(msgs, m)
	}
	return msgs, rows.Err()
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

func quoteFTSPhrase(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// HashSecret returns the lowercase hex SHA-256 hash of a token, code, or nonce.
func HashSecret(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// OAuthClient represents a dynamically registered OAuth client.
type OAuthClient struct {
	ClientID     string
	ClientName   string
	RedirectURIs []string
	CreatedAt    int64
}

// OAuthAuthRequest stores pending OAuth authorization state between /oauth/authorize and /oauth/callback.
type OAuthAuthRequest struct {
	ClientID            string
	RedirectURI         string
	ClientState         string
	CodeChallenge       string
	CodeChallengeMethod string
	Scope               string
	NonceHash           string
	Resource            string
	ExpiresAt           int64
}

// OAuthAuthCode stores a short-lived authorization code issued after Google OIDC login.
type OAuthAuthCode struct {
	ClientID            string
	RedirectURI         string
	CodeChallenge       string
	CodeChallengeMethod string
	Scope               string
	Email               string
	Subject             string
	Resource            string
	ExpiresAt           int64
}

// OAuthToken stores an access or refresh token record (keyed by SHA-256 hash).
type OAuthToken struct {
	Kind      string // "access" or "refresh"
	ClientID  string
	Scope     string
	Email     string
	Subject   string
	Resource  string
	ExpiresAt int64
	CreatedAt int64
}

// SaveOAuthClient stores a newly registered OAuth client.
func (s *Store) SaveOAuthClient(ctx context.Context, c OAuthClient) error {
	raw, err := json.Marshal(c.RedirectURIs)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO oauth_clients (client_id, client_name, redirect_uris, created_at)
		VALUES (?, ?, ?, ?)
	`, c.ClientID, c.ClientName, string(raw), c.CreatedAt)
	return err
}

// GetOAuthClient loads an OAuth client by ID.
func (s *Store) GetOAuthClient(ctx context.Context, clientID string) (*OAuthClient, error) {
	var c OAuthClient
	var raw string
	err := s.db.QueryRowContext(ctx, `
		SELECT client_id, client_name, redirect_uris, created_at
		FROM oauth_clients WHERE client_id = ?
	`, clientID).Scan(&c.ClientID, &c.ClientName, &raw, &c.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(raw), &c.RedirectURIs); err != nil {
		return nil, err
	}
	return &c, nil
}

// CountOAuthClients returns the total number of registered OAuth clients.
func (s *Store) CountOAuthClients(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM oauth_clients`).Scan(&n)
	return n, err
}

// SaveAuthRequest persists a pending authorization request keyed by state hash.
func (s *Store) SaveAuthRequest(ctx context.Context, state string, r OAuthAuthRequest) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO oauth_auth_requests
			(state_hash, client_id, redirect_uri, client_state, code_challenge, code_challenge_method, scope, nonce_hash, resource, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, HashSecret(state), r.ClientID, r.RedirectURI, r.ClientState, r.CodeChallenge, r.CodeChallengeMethod, r.Scope, r.NonceHash, r.Resource, r.ExpiresAt)
	return err
}

// ConsumeAuthRequest atomically retrieves and deletes a pending authorization request.
func (s *Store) ConsumeAuthRequest(ctx context.Context, state string, nowUnix int64) (*OAuthAuthRequest, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	h := HashSecret(state)
	var r OAuthAuthRequest
	err = tx.QueryRowContext(ctx, `
		SELECT client_id, redirect_uri, client_state, code_challenge, code_challenge_method, scope, nonce_hash, resource, expires_at
		FROM oauth_auth_requests WHERE state_hash = ?
	`, h).Scan(&r.ClientID, &r.RedirectURI, &r.ClientState, &r.CodeChallenge, &r.CodeChallengeMethod, &r.Scope, &r.NonceHash, &r.Resource, &r.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_auth_requests WHERE state_hash = ?`, h); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if r.ExpiresAt <= nowUnix {
		return nil, nil
	}
	return &r, nil
}

// SaveAuthCode persists a single-use authorization code keyed by its SHA-256 hash.
func (s *Store) SaveAuthCode(ctx context.Context, code string, c OAuthAuthCode) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO oauth_auth_codes
			(code_hash, client_id, redirect_uri, code_challenge, code_challenge_method, scope, email, subject, resource, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, HashSecret(code), c.ClientID, c.RedirectURI, c.CodeChallenge, c.CodeChallengeMethod, c.Scope, c.Email, c.Subject, c.Resource, c.ExpiresAt)
	return err
}

// ConsumeAuthCode atomically retrieves and deletes a single-use authorization code.
func (s *Store) ConsumeAuthCode(ctx context.Context, code string, nowUnix int64) (*OAuthAuthCode, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	h := HashSecret(code)
	var c OAuthAuthCode
	err = tx.QueryRowContext(ctx, `
		SELECT client_id, redirect_uri, code_challenge, code_challenge_method, scope, email, subject, resource, expires_at
		FROM oauth_auth_codes WHERE code_hash = ?
	`, h).Scan(&c.ClientID, &c.RedirectURI, &c.CodeChallenge, &c.CodeChallengeMethod, &c.Scope, &c.Email, &c.Subject, &c.Resource, &c.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_auth_codes WHERE code_hash = ?`, h); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if c.ExpiresAt <= nowUnix {
		return nil, nil
	}
	return &c, nil
}

// SaveOAuthToken stores a hashed access or refresh token.
func (s *Store) SaveOAuthToken(ctx context.Context, rawToken string, t OAuthToken) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO oauth_tokens (token_hash, kind, client_id, scope, email, subject, resource, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, HashSecret(rawToken), t.Kind, t.ClientID, t.Scope, t.Email, t.Subject, t.Resource, t.ExpiresAt, t.CreatedAt)
	return err
}

// GetOAuthToken returns a valid non-expired token of the specified kind.
func (s *Store) GetOAuthToken(ctx context.Context, rawToken, kind string, nowUnix int64) (*OAuthToken, error) {
	var t OAuthToken
	err := s.db.QueryRowContext(ctx, `
		SELECT kind, client_id, scope, email, subject, resource, expires_at, created_at
		FROM oauth_tokens WHERE token_hash = ? AND kind = ?
	`, HashSecret(rawToken), kind).Scan(&t.Kind, &t.ClientID, &t.Scope, &t.Email, &t.Subject, &t.Resource, &t.ExpiresAt, &t.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if t.ExpiresAt <= nowUnix {
		return nil, nil
	}
	return &t, nil
}

// ConsumeRefreshToken atomically fetches and deletes a refresh token (rotation).
func (s *Store) ConsumeRefreshToken(ctx context.Context, rawToken string, nowUnix int64) (*OAuthToken, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	h := HashSecret(rawToken)
	var t OAuthToken
	err = tx.QueryRowContext(ctx, `
		SELECT kind, client_id, scope, email, subject, resource, expires_at, created_at
		FROM oauth_tokens WHERE token_hash = ? AND kind = 'refresh'
	`, h).Scan(&t.Kind, &t.ClientID, &t.Scope, &t.Email, &t.Subject, &t.Resource, &t.ExpiresAt, &t.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM oauth_tokens WHERE token_hash = ?`, h); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if t.ExpiresAt <= nowUnix {
		return nil, nil
	}
	return &t, nil
}

// PruneExpiredOAuth removes expired auth requests, codes, and tokens.
func (s *Store) PruneExpiredOAuth(ctx context.Context, nowUnix int64) error {
	for _, tbl := range []string{"oauth_auth_requests", "oauth_auth_codes", "oauth_tokens"} {
		if _, err := s.db.ExecContext(ctx, "DELETE FROM "+tbl+" WHERE expires_at <= ?", nowUnix); err != nil {
			return err
		}
	}
	return nil
}

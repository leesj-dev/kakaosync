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
	db    *sql.DB
	chats []int64 // the only chats reads may return; nil means all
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
		// Every transaction here writes. Taking the write lock up front lets busy_timeout
		// queue them; upgrading from a read snapshot fails at once with SQLITE_BUSY.
		dsn = path + sep + "_txlock=immediate&_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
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

// OnlyChats returns a view of the same database whose reads return nothing
// from outside the given chats. An empty list hides every chat.
func (s *Store) OnlyChats(ids []int64) *Store {
	return &Store{db: s.db, chats: append([]int64{}, ids...)}
}

// Limited reports whether this is a view made by OnlyChats.
func (s *Store) Limited() bool {
	return s.chats != nil
}

// appendChatLimit confines a query to the chats this store may read. Every
// query that returns chats or messages must go through it.
func (s *Store) appendChatLimit(conds []string, args []any, column string) ([]string, []any) {
	if s.chats == nil {
		return conds, args
	}
	for _, id := range s.chats {
		args = append(args, id)
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(s.chats)), ",")
	return append(conds, column+" IN ("+marks+")"), args
}

func whereClause(conds []string) string {
	if len(conds) == 0 {
		return ""
	}
	return "WHERE " + strings.Join(conds, " AND ")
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

DROP TRIGGER IF EXISTS messages_au;
CREATE TRIGGER messages_au AFTER UPDATE OF text ON messages WHEN old.text IS NOT new.text BEGIN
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

// UpsertResult reports what UpsertMessages changed.
type UpsertResult struct {
	Inserted int
	Updated  int
	MaxLogID int64
}

// UpsertMessages stores a batch of messages keyed by log_id. Sending a message
// again is a no-op unless its content changed. An empty name or text never
// replaces a known one, so a later, less complete read cannot erase history.
func (s *Store) UpsertMessages(ctx context.Context, msgs []model.Message, now time.Time) (UpsertResult, error) {
	var out UpsertResult
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback() }()

	insert, err := tx.PrepareContext(ctx, `
		INSERT INTO messages
			(log_id, chat_id, chat_name, sender_id, sender, text, message_type, timestamp, is_from_me, ingested_at)
		VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
		ON CONFLICT(log_id) DO NOTHING
	`)
	if err != nil {
		return out, err
	}
	defer func() { _ = insert.Close() }()

	update, err := tx.PrepareContext(ctx, `
		UPDATE messages SET
			chat_id = ?2,
			chat_name = COALESCE(NULLIF(?3, ''), chat_name),
			sender_id = ?4,
			sender = COALESCE(NULLIF(?5, ''), sender),
			text = COALESCE(NULLIF(?6, ''), text),
			message_type = ?7,
			timestamp = ?8,
			is_from_me = ?9
		WHERE log_id = ?1 AND (
			chat_id != ?2 OR sender_id != ?4 OR message_type != ?7 OR timestamp != ?8 OR is_from_me != ?9
			OR (?3 != '' AND chat_name != ?3)
			OR (?5 != '' AND sender != ?5)
			OR (?6 != '' AND text != ?6)
		)
	`)
	if err != nil {
		return out, err
	}
	defer func() { _ = update.Close() }()

	nowStr := now.UTC().Format(time.RFC3339)
	for _, m := range msgs {
		if !model.ValidLogID(m.LogID) {
			continue
		}
		args := []any{
			m.LogID, m.ChatID, m.ChatName, m.SenderID, m.Sender,
			m.Text, m.MessageType, normalizeTimestamp(m.Timestamp), m.IsFromMe,
		}
		inserted, err := execCount(ctx, insert, append(args, nowStr)...)
		if err != nil {
			return out, fmt.Errorf("insert message %d: %w", m.LogID, err)
		}
		if inserted > 0 {
			out.Inserted++
			continue
		}
		updated, err := execCount(ctx, update, args...)
		if err != nil {
			return out, fmt.Errorf("update message %d: %w", m.LogID, err)
		}
		out.Updated += int(updated)
	}

	if err := setMeta(ctx, tx, metaLastSynced, nowStr); err != nil {
		return out, err
	}
	if err := tx.QueryRowContext(ctx, maxLogIDQuery, model.PlaceholderLogID).Scan(&out.MaxLogID); err != nil {
		return out, err
	}
	return out, tx.Commit()
}

const (
	metaLastSynced = "last_synced_at"
	metaAgentSeen  = "agent_seen_at"

	maxLogIDQuery = `SELECT COALESCE(MAX(log_id), 0) FROM messages WHERE log_id < ?`
)

func execCount(ctx context.Context, stmt *sql.Stmt, args ...any) (int64, error) {
	res, err := stmt.ExecContext(ctx, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func setMeta(ctx context.Context, tx *sql.Tx, key, value string) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO meta(key, value) VALUES(?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, key, value)
	return err
}

func (s *Store) meta(ctx context.Context, key string) (string, error) {
	var value string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return value, err
}

// normalizeTimestamp renders t the one way range filters can compare as text:
// UTC with second precision. Unparseable input is kept as is.
func normalizeTimestamp(t string) string {
	parsed, err := time.Parse(time.RFC3339, t)
	if err != nil {
		return t
	}
	return parsed.UTC().Format(time.RFC3339)
}

// UpsertChats inserts or updates chat metadata. The agent sends it on a timer,
// so it also records that the agent is alive.
func (s *Store) UpsertChats(ctx context.Context, chats []model.Chat, now time.Time) (int, error) {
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
			display_name = CASE WHEN excluded.display_name NOT IN ('', '`+model.UnknownChatName+`') OR chats.display_name = '' THEN excluded.display_name ELSE chats.display_name END,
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

	if err := setMeta(ctx, tx, metaAgentSeen, nowStr); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return count, nil
}

// Cursor returns the current high-water mark and archive counts.
func (s *Store) Cursor(ctx context.Context) (model.CursorResponse, error) {
	var out model.CursorResponse
	if err := s.db.QueryRowContext(ctx, maxLogIDQuery, model.PlaceholderLogID).Scan(&out.MaxLogID); err != nil {
		return out, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages`).Scan(&out.MessageCount); err != nil {
		return out, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats`).Scan(&out.ChatCount); err != nil {
		return out, err
	}
	var err error
	out.LastSyncedAt, err = s.meta(ctx, metaLastSynced)
	return out, err
}

// SyncStatus returns detailed sync health stats for MCP tools.
func (s *Store) SyncStatus(ctx context.Context) (model.SyncStatus, error) {
	cur, err := s.Cursor(ctx)
	if err != nil {
		return model.SyncStatus{}, err
	}
	if s.Limited() {
		if err := s.limitCursor(ctx, &cur); err != nil {
			return model.SyncStatus{}, err
		}
	}
	out := model.SyncStatus{
		MaxLogID:     cur.MaxLogID,
		MessageCount: cur.MessageCount,
		ChatCount:    cur.ChatCount,
		LastSyncedAt: cur.LastSyncedAt,
	}
	if out.AgentSeenAt, err = s.meta(ctx, metaAgentSeen); err != nil {
		return model.SyncStatus{}, err
	}
	conds, args := s.appendChatLimit(nil, nil, "chat_id")
	where := whereClause(conds)
	// Two subqueries, because SQLite only uses the index for a lone MIN or MAX.
	err = s.db.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT COALESCE((SELECT MIN(timestamp) FROM messages %[1]s), ''), COALESCE((SELECT MAX(timestamp) FROM messages %[1]s), '')
	`, where), append(args, args...)...).Scan(&out.OldestAt, &out.NewestAt)
	return out, err
}

// limitCursor replaces the archive-wide figures with those of the readable
// chats. LastSyncedAt is cleared, since it moves when a hidden chat gets a
// message. Cursor itself stays archive-wide, because the agent resumes from it.
func (s *Store) limitCursor(ctx context.Context, cur *model.CursorResponse) error {
	cur.LastSyncedAt = ""
	conds, args := s.appendChatLimit([]string{"log_id < ?"}, []any{model.PlaceholderLogID}, "chat_id")
	if err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(log_id), 0), COUNT(*) FROM messages `+whereClause(conds), args...,
	).Scan(&cur.MaxLogID, &cur.MessageCount); err != nil {
		return err
	}
	conds, args = s.appendChatLimit(nil, nil, "id")
	return s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats `+whereClause(conds), args...).Scan(&cur.ChatCount)
}

// ListChats returns chats ordered by most recent message activity, optionally filtered by substring.
func (s *Store) ListChats(ctx context.Context, query string, limit int) ([]model.Chat, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}

	var conds []string
	var args []any
	if query = strings.TrimSpace(query); query != "" {
		conds = append(conds, `display_name LIKE ? ESCAPE '\'`)
		args = append(args, "%"+escapeLike(query)+"%")
	}
	conds, args = s.appendChatLimit(conds, args, "id")
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT id, type, display_name, member_count, unread_count, last_message_at
		FROM chats
		%s
		ORDER BY last_message_at DESC, id DESC
		LIMIT ?
	`, whereClause(conds)), args...)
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
	Since       time.Time // inclusive lower bound; zero means unbounded
	Until       time.Time // inclusive upper bound; zero means unbounded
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
	conds, args = s.appendChatLimit(conds, args, "m.chat_id")
	conds, args = appendTimeRange(conds, args, f.Since, f.Until)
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
	`, whereClause(conds))

	return s.scanMessages(ctx, q, args...)
}

// SearchFilter controls SearchMessages queries.
type SearchFilter struct {
	Query  string
	ChatID int64
	Since  time.Time
	Until  time.Time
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
	conds, args = s.appendChatLimit(conds, args, "m.chat_id")
	conds, args = appendTimeRange(conds, args, f.Since, f.Until)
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

// appendTimeRange adds bounds in the format normalizeTimestamp stores.
func appendTimeRange(conds []string, args []any, since, until time.Time) ([]string, []any) {
	if !since.IsZero() {
		// Stored timestamps have no fraction, so round a fractional bound up.
		if t := since.Truncate(time.Second); !t.Equal(since) {
			since = t.Add(time.Second)
		}
		conds = append(conds, "m.timestamp >= ?")
		args = append(args, since.UTC().Format(time.RFC3339))
	}
	if !until.IsZero() {
		conds = append(conds, "m.timestamp <= ?")
		args = append(args, until.UTC().Format(time.RFC3339))
	}
	return conds, args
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

// ErrClientLimit means every registered client is in use, so none could make
// room for a new one.
var ErrClientLimit = errors.New("oauth client limit reached")

// SaveOAuthClient stores a newly registered OAuth client, keeping at most
// maxClients. Registration is open to anyone, so at the limit it evicts clients
// that never completed a login: those without an authorization in progress
// first, then the oldest. Clients holding a live token or code are kept.
func (s *Store) SaveOAuthClient(ctx context.Context, c OAuthClient, maxClients int) error {
	raw, err := json.Marshal(c.RedirectURIs)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var count int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM oauth_clients`).Scan(&count); err != nil {
		return err
	}
	if excess := count - maxClients + 1; excess > 0 {
		res, err := tx.ExecContext(ctx, `
			DELETE FROM oauth_clients WHERE client_id IN (
				SELECT client_id FROM oauth_clients c
				WHERE NOT EXISTS (SELECT 1 FROM oauth_tokens t WHERE t.client_id = c.client_id AND t.expires_at > ?1)
				  AND NOT EXISTS (SELECT 1 FROM oauth_auth_codes a WHERE a.client_id = c.client_id AND a.expires_at > ?1)
				ORDER BY EXISTS (SELECT 1 FROM oauth_auth_requests r WHERE r.client_id = c.client_id AND r.expires_at > ?1),
				         created_at, rowid
				LIMIT ?2
			)
		`, c.CreatedAt, excess)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n < int64(excess) {
			return ErrClientLimit
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO oauth_clients (client_id, client_name, redirect_uris, created_at)
		VALUES (?, ?, ?, ?)
	`, c.ClientID, c.ClientName, string(raw), c.CreatedAt); err != nil {
		return err
	}
	return tx.Commit()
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

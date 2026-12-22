package model

import (
	"math"
	"time"
)

// PlaceholderLogID is the log_id KakaoTalk gives a message until the server
// assigns the real one. Storing it would pin the sync cursor to the maximum.
const PlaceholderLogID = math.MaxInt64

// UnknownChatName is what kakaocli reports for a chat it cannot name.
const UnknownChatName = "(unknown)"

// deletedTypeFlag is added to a message's type when its sender deletes it.
const deletedTypeFlag = 1 << 14

// ValidLogID reports whether id identifies a stored message.
func ValidLogID(id int64) bool {
	return id > 0 && id != PlaceholderLogID
}

// LogIDSpan converts a duration to the matching distance between log IDs:
// log_id >> 23 counts milliseconds.
func LogIDSpan(d time.Duration) int64 {
	return d.Milliseconds() << 23
}

// Message matches the NDJSON output of `kakaocli sync --follow`.
type Message struct {
	Type        string `json:"type,omitempty"`
	LogID       int64  `json:"log_id"`
	ChatID      int64  `json:"chat_id"`
	ChatName    string `json:"chat_name,omitempty"`
	SenderID    int64  `json:"sender_id"`
	Sender      string `json:"sender,omitempty"`
	Text        string `json:"text,omitempty"`
	MessageType int    `json:"message_type"`
	Timestamp   string `json:"timestamp"`
	IsFromMe    bool   `json:"is_from_me"`
}

// IsDeleted reports whether the sender deleted the message for everyone.
func (m Message) IsDeleted() bool {
	return m.MessageType&deletedTypeFlag != 0
}

// Chat matches the JSON output of `kakaocli chats --json`.
type Chat struct {
	ID            int64  `json:"id"`
	Type          string `json:"type"`
	DisplayName   string `json:"display_name"`
	MemberCount   int    `json:"member_count"`
	UnreadCount   int    `json:"unread_count"`
	LastMessageAt string `json:"last_message_at,omitempty"`
}

// CursorResponse is returned by GET /ingest/cursor.
type CursorResponse struct {
	MaxLogID     int64  `json:"max_log_id"`
	MessageCount int64  `json:"message_count"`
	ChatCount    int64  `json:"chat_count"`
	LastSyncedAt string `json:"last_synced_at,omitempty"`
}

// IngestMessagesResponse is returned by POST /ingest/messages.
type IngestMessagesResponse struct {
	Received int   `json:"received"`
	Inserted int   `json:"inserted"`
	Updated  int   `json:"updated"`
	MaxLogID int64 `json:"max_log_id"`
}

// IngestChatsResponse is returned by POST /ingest/chats.
type IngestChatsResponse struct {
	Upserted int `json:"upserted"`
}

// SyncStatus summarizes archive health for MCP tools.
type SyncStatus struct {
	MaxLogID     int64  `json:"max_log_id"`
	MessageCount int64  `json:"message_count"`
	ChatCount    int64  `json:"chat_count"`
	LastSyncedAt string `json:"last_synced_at,omitempty"`
	AgentSeenAt  string `json:"agent_seen_at,omitempty"`
	OldestAt     string `json:"oldest_message_at,omitempty"`
	NewestAt     string `json:"newest_message_at,omitempty"`
}

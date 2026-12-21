package store

import (
	"context"
	"testing"
	"time"

	"kakaosync/internal/model"
)

func TestUpsertMessagesIdempotentAndSearch(t *testing.T) {
	ctx := context.Background()
	st, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	if _, err := st.UpsertChats(ctx, []model.Chat{
		{ID: 100, Type: "MultiChat", DisplayName: "개발팀", MemberCount: 5, LastMessageAt: "2026-12-21T02:00:00Z"},
		{ID: 200, Type: "DirectChat", DisplayName: "민수", MemberCount: 2, LastMessageAt: "2026-12-21T01:00:00Z"},
	}, now); err != nil {
		t.Fatalf("upsert chats: %v", err)
	}

	batch := []model.Message{
		{LogID: 10, ChatID: 100, ChatName: "", SenderID: 1, Sender: "지훈", Text: "오늘 점심에 국밥 먹으러 갈까요?", MessageType: 1, Timestamp: "2026-12-21T01:55:00Z"},
		{LogID: 11, ChatID: 100, SenderID: 2, Sender: "Me", Text: "좋아요 회의 끝나고 12시에 나가죠", MessageType: 1, Timestamp: "2026-12-21T01:56:00Z", IsFromMe: true},
		{LogID: 12, ChatID: 200, SenderID: 3, Sender: "민수", Text: "프로젝트 배포 완료했습니다!", MessageType: 1, Timestamp: "2026-12-21T02:00:00Z"},
	}

	inserted, maxID, err := st.UpsertMessages(ctx, batch, now)
	if err != nil {
		t.Fatalf("upsert messages: %v", err)
	}
	if inserted != 3 || maxID != 12 {
		t.Fatalf("got inserted=%d maxID=%d, want 3, 12", inserted, maxID)
	}

	// Re-inserting same batch must be idempotent.
	inserted2, maxID2, err := st.UpsertMessages(ctx, batch, now)
	if err != nil {
		t.Fatalf("re-upsert messages: %v", err)
	}
	if inserted2 != 0 || maxID2 != 12 {
		t.Fatalf("got inserted=%d maxID=%d, want 0, 12", inserted2, maxID2)
	}

	// 2-rune Korean query falls back to LIKE.
	resShort, err := st.SearchMessages(ctx, SearchFilter{Query: "국밥"})
	if err != nil {
		t.Fatalf("search short query: %v", err)
	}
	if len(resShort) != 1 || resShort[0].LogID != 10 || resShort[0].ChatName != "개발팀" {
		t.Fatalf("unexpected short search results: %+v", resShort)
	}

	// >= 3-rune Korean query uses FTS5 trigram.
	resFTS, err := st.SearchMessages(ctx, SearchFilter{Query: "배포 완료"})
	if err != nil {
		t.Fatalf("search fts query: %v", err)
	}
	if len(resFTS) != 1 || resFTS[0].LogID != 12 || resFTS[0].ChatName != "민수" {
		t.Fatalf("unexpected fts search results: %+v", resFTS)
	}

	// ListChats filter.
	chats, err := st.ListChats(ctx, "개발", 10)
	if err != nil || len(chats) != 1 || chats[0].ID != 100 {
		t.Fatalf("unexpected chats: %+v (err=%v)", chats, err)
	}
}

func TestOAuthStoreLifecycle(t *testing.T) {
	ctx := context.Background()
	st, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := int64(1700000000)
	if err := st.SaveAuthCode(ctx, "code-123", OAuthAuthCode{
		ClientID:            "cli-1",
		RedirectURI:         "https://claude.ai/api/mcp/auth_callback",
		CodeChallenge:       "chal",
		CodeChallengeMethod: "S256",
		Scope:               "mcp:read offline_access",
		Email:               "me@example.com",
		ExpiresAt:           now + 300,
	}); err != nil {
		t.Fatalf("save auth code: %v", err)
	}

	got, err := st.ConsumeAuthCode(ctx, "code-123", now)
	if err != nil || got == nil || got.Email != "me@example.com" {
		t.Fatalf("consume auth code: got=%+v err=%v", got, err)
	}
	// Single-use: second consume returns nil.
	again, err := st.ConsumeAuthCode(ctx, "code-123", now)
	if err != nil || again != nil {
		t.Fatalf("expected nil on replay, got=%+v err=%v", again, err)
	}

	if err := st.SaveOAuthToken(ctx, "rt-1", OAuthToken{
		Kind:      "refresh",
		ClientID:  "cli-1",
		Scope:     "mcp:read offline_access",
		Email:     "me@example.com",
		ExpiresAt: now + 3600,
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("save refresh token: %v", err)
	}

	rt, err := st.ConsumeRefreshToken(ctx, "rt-1", now)
	if err != nil || rt == nil {
		t.Fatalf("consume refresh token: got=%+v err=%v", rt, err)
	}
	rt2, err := st.ConsumeRefreshToken(ctx, "rt-1", now)
	if err != nil || rt2 != nil {
		t.Fatalf("expected nil on refresh replay, got=%+v err=%v", rt2, err)
	}
}

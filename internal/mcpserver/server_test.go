package mcpserver

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"kakaosync/internal/model"
	"kakaosync/internal/store"
)

func TestMCPToolsEndToEnd(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	const (
		chatID int64 = 183920495820394812
		logID1 int64 = 4000399172747614212
		logID2 int64 = 4000399172747614299
	)
	now := time.Now().UTC()
	_, _ = st.UpsertChats(ctx, []model.Chat{
		{ID: chatID, Type: "MultiChat", DisplayName: "프로젝트방", MemberCount: 4, LastMessageAt: now.Format(time.RFC3339)},
	}, now)
	_, _ = st.UpsertMessages(ctx, []model.Message{
		{LogID: logID1, ChatID: chatID, SenderID: 1, Sender: "영희", Text: "내일 오전 미팅 자료 공유합니다", MessageType: 1, Timestamp: now.Add(-10 * time.Minute).Format(time.RFC3339)},
		{LogID: logID2, ChatID: chatID, SenderID: 2, Sender: "Me", Text: "확인했어요!", MessageType: 1, Timestamp: now.Add(-5 * time.Minute).Format(time.RFC3339), IsFromMe: true},
	}, now)

	srv := NewServer(st, "test")
	tServer, tClient := mcp.NewInMemoryTransports()
	serverSession, err := srv.Connect(ctx, tServer, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	defer func() { _ = serverSession.Close() }()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, tClient, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	defer func() { _ = session.Close() }()

	listRes, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("list tools: %v", err)
	}
	if len(listRes.Tools) != 5 {
		t.Fatalf("expected 5 tools, got %d", len(listRes.Tools))
	}

	searchRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "search_messages",
		Arguments: map[string]any{"query": "미팅 자료", "chat_id": "183920495820394812"},
	})
	if err != nil || searchRes.IsError {
		t.Fatalf("search_messages failed: err=%v res=%+v", err, searchRes)
	}
	tc, ok := searchRes.Content[0].(*mcp.TextContent)
	if !ok || !strings.Contains(tc.Text, "영희") || !strings.Contains(tc.Text, "프로젝트방") || !strings.Contains(tc.Text, "4000399172747614212") {
		t.Fatalf("unexpected search output (64-bit ID precision check): %+v", searchRes.Content)
	}

	// Verify exact pagination with 64-bit before_log_id
	pageRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "get_messages",
		Arguments: map[string]any{"chat_id": "183920495820394812", "before_log_id": "4000399172747614299"},
	})
	if err != nil || pageRes.IsError {
		t.Fatalf("get_messages failed: err=%v res=%+v", err, pageRes)
	}
	ptc := pageRes.Content[0].(*mcp.TextContent)
	if !strings.Contains(ptc.Text, "4000399172747614212") || strings.Contains(ptc.Text, "4000399172747614299") {
		t.Fatalf("unexpected pagination output: %s", ptc.Text)
	}

	statusRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "get_sync_status",
		Arguments: map[string]any{},
	})
	if err != nil || statusRes.IsError {
		t.Fatalf("get_sync_status failed: err=%v res=%+v", err, statusRes)
	}
	stc := statusRes.Content[0].(*mcp.TextContent)
	if !strings.Contains(stc.Text, `"max_log_id":"4000399172747614299"`) {
		t.Fatalf("expected exact string max_log_id, got: %s", stc.Text)
	}
}

func TestLimitedServerNeverMentionsOtherChats(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := time.Now().UTC()
	_, _ = st.UpsertChats(ctx, []model.Chat{{ID: 100, DisplayName: "가족방"}, {ID: 200, DisplayName: "회사방"}}, now)
	_, _ = st.UpsertMessages(ctx, []model.Message{
		{LogID: 1001, ChatID: 100, Sender: "영희", Text: "저녁 약속 장소", Timestamp: now.Format(time.RFC3339)},
		{LogID: 2002, ChatID: 200, Sender: "철수", Text: "회의 약속 장소", Timestamp: now.Format(time.RFC3339)},
	}, now)

	tServer, tClient := mcp.NewInMemoryTransports()
	serverSession, err := NewServer(st.OnlyChats([]int64{100}), "test").Connect(ctx, tServer, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	defer func() { _ = serverSession.Close() }()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil).Connect(ctx, tClient, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	defer func() { _ = session.Close() }()

	if got := session.InitializeResult().Instructions; !strings.HasSuffix(got, limitedInstructions) {
		t.Errorf("instructions do not mention the limit: %q", got)
	}

	for _, tc := range []struct {
		tool, want string
		args       map[string]any
	}{
		{"list_chats", "가족방", map[string]any{}},
		{"list_chats", "", map[string]any{"query": "회사"}},
		{"get_messages", "저녁", map[string]any{}},
		{"get_messages", "", map[string]any{"chat_id": "200"}},
		{"get_messages", "저녁", map[string]any{"chat_id": "-200"}},
		{"search_messages", "저녁", map[string]any{"query": "약속"}},
		{"search_messages", "저녁", map[string]any{"query": "약속 장소"}},
		{"search_messages", "", map[string]any{"query": "약속 장소", "chat_id": "200"}},
		{"get_recent_messages", "저녁", map[string]any{}},
		{"get_sync_status", `"message_count":1`, map[string]any{}},
	} {
		res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tc.tool, Arguments: tc.args})
		if err != nil || res.IsError {
			t.Fatalf("%s %v: err=%v res=%+v", tc.tool, tc.args, err, res)
		}
		text := res.Content[0].(*mcp.TextContent).Text
		if !strings.Contains(text, tc.want) {
			t.Errorf("%s %v = %s, want %q in it", tc.tool, tc.args, text, tc.want)
		}
		for _, hidden := range []string{"회사방", "철수", "회의", "2002", `"200"`, `"last_synced_at"`} {
			if strings.Contains(text, hidden) {
				t.Errorf("%s %v leaked %q: %s", tc.tool, tc.args, hidden, text)
			}
		}
	}
}

func TestParseTimeRange(t *testing.T) {
	kst := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 22, 15, 0, 0, 0, kst)
	for _, tc := range []struct{ since, until, wantSince, wantUntil string }{
		{"2026-12-22T09:00:00+09:00", "", "2026-12-22T00:00:00Z", ""},
		{"2026-12-22T00:00:00Z", "2026-12-22T01:00:00.5Z", "2026-12-22T00:00:00Z", "2026-12-22T01:00:00Z"},
		{"2026-12-21", "2026-12-21", "2026-12-20T15:00:00Z", "2026-12-21T14:59:59Z"},
		{"2026-12-22T09:00", "2026-12-22 10:00:00", "2026-12-22T00:00:00Z", "2026-12-22T01:00:00Z"},
		{" 7D ", "1h", "2026-12-15T06:00:00Z", "2026-12-22T05:00:00Z"},
		{"2w", "", "2026-12-08T06:00:00Z", ""},
	} {
		since, until, err := parseTimeRange(tc.since, tc.until, now)
		if err != nil {
			t.Errorf("%q..%q: %v", tc.since, tc.until, err)
			continue
		}
		for _, c := range []struct {
			got  time.Time
			want string
		}{{since, tc.wantSince}, {until, tc.wantUntil}} {
			got := ""
			if !c.got.IsZero() {
				got = c.got.UTC().Format(time.RFC3339)
			}
			if got != c.want {
				t.Errorf("%q..%q: got %q, want %q", tc.since, tc.until, got, c.want)
			}
		}
	}
	for _, bad := range []string{"yesterday", "2026-13-01", "0d", "-3h", "99999999999d", "d"} {
		if _, _, err := parseTimeRange(bad, "", now); err == nil {
			t.Errorf("%q must be rejected", bad)
		}
	}
}

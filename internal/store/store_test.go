package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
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

	res, err := st.UpsertMessages(ctx, batch, now)
	if err != nil {
		t.Fatalf("upsert messages: %v", err)
	}
	if want := (UpsertResult{Inserted: 3, MaxLogID: 12}); res != want {
		t.Fatalf("got %+v, want %+v", res, want)
	}

	// Re-inserting same batch must be idempotent.
	res, err = st.UpsertMessages(ctx, batch, now)
	if err != nil {
		t.Fatalf("re-upsert messages: %v", err)
	}
	if want := (UpsertResult{MaxLogID: 12}); res != want {
		t.Fatalf("got %+v, want %+v", res, want)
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

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	st, err := Open(path)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func upsert(t *testing.T, st *Store, m model.Message) UpsertResult {
	t.Helper()
	res, err := st.UpsertMessages(t.Context(), []model.Message{m}, time.Unix(0, 0))
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	return res
}

func TestUpsertMessagesAppliesChanges(t *testing.T) {
	ctx := t.Context()
	st := openTestStore(t, ":memory:")
	m := model.Message{LogID: 10, ChatID: 1, SenderID: 5, Text: "처음 보낸 문장", MessageType: 1, Timestamp: "2026-12-21T01:00:00Z"}
	upsert(t, st, m)

	m.Sender, m.Text = "오픈닉", "고친 문장입니다"
	if res := upsert(t, st, m); res.Inserted != 0 || res.Updated != 1 {
		t.Fatalf("changed message: got %+v", res)
	}
	if res := upsert(t, st, m); res.Updated != 0 {
		t.Fatalf("unchanged message must not count as updated: %+v", res)
	}
	for query, want := range map[string]int{"고친 문장": 1, "처음 보낸": 0} {
		if got, err := st.SearchMessages(ctx, SearchFilter{Query: query}); err != nil || len(got) != want {
			t.Fatalf("search %q: got %+v err=%v, want %d", query, got, err, want)
		}
	}

	// A deletion only changes the type, and a read that lost the name or text must not erase them.
	upsert(t, st, model.Message{LogID: 10, ChatID: 1, SenderID: 5, MessageType: 16385, Timestamp: m.Timestamp})
	got, err := st.GetMessages(ctx, MessageFilter{})
	if err != nil || len(got) != 1 || got[0].Sender != "오픈닉" || got[0].Text != "고친 문장입니다" || !got[0].IsDeleted() {
		t.Fatalf("after deletion: got %+v err=%v", got, err)
	}
	if got, _ := st.SearchMessages(ctx, SearchFilter{Query: "고친 문장"}); len(got) != 1 {
		t.Fatalf("search index lost an unchanged text")
	}
}

func TestPlaceholderLogIDNeverReachesTheCursor(t *testing.T) {
	st := openTestStore(t, ":memory:")
	upsert(t, st, model.Message{LogID: 10, ChatID: 1, Timestamp: "2026-12-21T01:00:00Z"})
	if res := upsert(t, st, model.Message{LogID: model.PlaceholderLogID, ChatID: 1, Timestamp: "2026-12-21T01:00:00Z"}); res.Inserted != 0 || res.MaxLogID != 10 {
		t.Fatalf("got %+v", res)
	}
	// Archives written before the check existed may already contain one.
	if _, err := st.db.Exec(`INSERT INTO messages(log_id, chat_id, timestamp, ingested_at) VALUES(?, 1, '', '')`, int64(model.PlaceholderLogID)); err != nil {
		t.Fatal(err)
	}
	if cur, err := st.Cursor(t.Context()); err != nil || cur.MaxLogID != 10 {
		t.Fatalf("cursor: got %+v err=%v", cur, err)
	}
}

func TestTimeRangeComparesInstants(t *testing.T) {
	st := openTestStore(t, ":memory:")
	upsert(t, st, model.Message{LogID: 1, ChatID: 1, Text: "정오 메시지", Timestamp: "2026-12-22T12:00:00+09:00"})
	kst := time.FixedZone("KST", 9*3600)
	noon := time.Date(2026, 12, 22, 12, 0, 0, 0, kst)
	for name, tc := range map[string]struct {
		since, until time.Time
		want         int
	}{
		"since same instant":  {since: noon, want: 1},
		"since just after":    {since: noon.Add(time.Millisecond), want: 0},
		"until same instant":  {until: noon.Add(time.Millisecond), want: 1},
		"until just before":   {until: noon.Add(-time.Second), want: 0},
		"since other offset":  {since: noon.UTC(), until: noon.UTC(), want: 1},
		"since in the future": {since: noon.Add(time.Hour), want: 0},
	} {
		got, err := st.GetMessages(t.Context(), MessageFilter{Since: tc.since, Until: tc.until})
		if err != nil || len(got) != tc.want {
			t.Errorf("%s: got %d messages err=%v, want %d", name, len(got), err, tc.want)
		}
		found, err := st.SearchMessages(t.Context(), SearchFilter{Query: "정오 메시지", Since: tc.since, Until: tc.until})
		if err != nil || len(found) != tc.want {
			t.Errorf("%s: search got %d messages err=%v, want %d", name, len(found), err, tc.want)
		}
	}
}

func TestUpsertChatsKeepsKnownName(t *testing.T) {
	st := openTestStore(t, ":memory:")
	for _, name := range []string{"(unknown)", "동아리", "(unknown)", ""} {
		if _, err := st.UpsertChats(t.Context(), []model.Chat{{ID: 1, DisplayName: name}}, time.Unix(0, 0)); err != nil {
			t.Fatal(err)
		}
	}
	chats, err := st.ListChats(t.Context(), "", 10)
	if err != nil || len(chats) != 1 || chats[0].DisplayName != "동아리" {
		t.Fatalf("got %+v err=%v", chats, err)
	}
	if status, err := st.SyncStatus(t.Context()); err != nil || status.AgentSeenAt == "" || status.LastSyncedAt != "" {
		t.Fatalf("got %+v err=%v", status, err)
	}
}

func TestSaveOAuthClientEvictsUnusedClients(t *testing.T) {
	ctx := t.Context()
	st := openTestStore(t, ":memory:")
	save := func(id string, at int64) error {
		return st.SaveOAuthClient(ctx, OAuthClient{ClientID: id, CreatedAt: at}, 3)
	}
	token := func(raw, client string, expires int64) {
		t.Helper()
		if err := st.SaveOAuthToken(ctx, raw, OAuthToken{Kind: "refresh", ClientID: client, ExpiresAt: expires}); err != nil {
			t.Fatal(err)
		}
	}
	exists := func(id string) bool {
		c, err := st.GetOAuthClient(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return c != nil
	}

	for i, id := range []string{"in-use", "logging-in", "idle"} {
		if err := save(id, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	token("t1", "in-use", 1000)
	if err := st.SaveAuthRequest(ctx, "s", OAuthAuthRequest{ClientID: "logging-in", ExpiresAt: 1000}); err != nil {
		t.Fatal(err)
	}

	if err := save("new", 10); err != nil {
		t.Fatal(err)
	}
	if exists("idle") || !exists("in-use") || !exists("logging-in") || !exists("new") {
		t.Fatal("expected only the idle client to be evicted")
	}

	token("t2", "logging-in", 1000)
	token("t3", "new", 1000)
	if err := save("one-too-many", 11); !errors.Is(err, ErrClientLimit) {
		t.Fatalf("got %v, want ErrClientLimit", err)
	}
	// Once the tokens expire there is room again.
	if err := save("later", 2000); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentWritersDoNotFail(t *testing.T) {
	ctx := t.Context()
	st := openTestStore(t, filepath.Join(t.TempDir(), "test.db"))
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for i := range 25 {
				id := int64(worker*100 + i + 1)
				if _, err := st.UpsertMessages(ctx, []model.Message{{LogID: id, Timestamp: "2026-12-21T01:00:00Z"}}, time.Unix(0, 0)); err != nil {
					t.Errorf("upsert: %v", err)
				}
				code := fmt.Sprint("code-", id)
				if err := st.SaveAuthCode(ctx, code, OAuthAuthCode{ExpiresAt: 100}); err != nil {
					t.Errorf("save code: %v", err)
				}
				if got, err := st.ConsumeAuthCode(ctx, code, 0); err != nil || got == nil {
					t.Errorf("consume code: %v %v", got, err)
				}
			}
		})
	}
	wg.Wait()
}

func TestOnlyChatsHidesOtherChats(t *testing.T) {
	st := openTestStore(t, ":memory:")
	ctx := t.Context()
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	if _, err := st.UpsertChats(ctx, []model.Chat{
		{ID: 100, DisplayName: "가족 모임"},
		{ID: 200, DisplayName: "회사 모임"},
		{ID: 300, DisplayName: "동네 모임"},
	}, now); err != nil {
		t.Fatal(err)
	}
	for i, chatID := range []int64{200, 100, 300, 100, 200} {
		upsert(t, st, model.Message{
			LogID: int64(i + 1), ChatID: chatID, Text: "모임 장소 공지",
			Timestamp: now.Add(time.Duration(i) * time.Hour).Format(time.RFC3339),
		})
	}

	for _, tc := range []struct {
		name           string
		st             *Store
		chats, logs    []int64
		oldest, newest string
	}{
		{"all", st, []int64{300, 200, 100}, []int64{1, 2, 3, 4, 5}, "2026-12-25T00:00:00Z", "2026-12-25T04:00:00Z"},
		{"one", st.OnlyChats([]int64{100}), []int64{100}, []int64{2, 4}, "2026-12-25T01:00:00Z", "2026-12-25T03:00:00Z"},
		{"two", st.OnlyChats([]int64{100, 300}), []int64{300, 100}, []int64{2, 3, 4}, "2026-12-25T01:00:00Z", "2026-12-25T03:00:00Z"},
		{"unknown", st.OnlyChats([]int64{999}), nil, nil, "", ""},
		{"none", st.OnlyChats(nil), nil, nil, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, query := range []string{"", "모임"} {
				chats, err := tc.st.ListChats(ctx, query, 10)
				if err != nil {
					t.Fatal(err)
				}
				var ids []int64
				for _, c := range chats {
					ids = append(ids, c.ID)
				}
				if !slices.Equal(ids, tc.chats) {
					t.Errorf("ListChats(%q) = %v, want %v", query, ids, tc.chats)
				}
			}

			reads := map[string]func(chatID int64) ([]model.Message, error){
				"GetMessages": func(chatID int64) ([]model.Message, error) {
					return tc.st.GetMessages(ctx, MessageFilter{ChatID: chatID})
				},
				"SearchMessages/like": func(chatID int64) ([]model.Message, error) {
					return tc.st.SearchMessages(ctx, SearchFilter{Query: "공지", ChatID: chatID, Since: now})
				},
				"SearchMessages/fts": func(chatID int64) ([]model.Message, error) {
					return tc.st.SearchMessages(ctx, SearchFilter{Query: "모임 장소", ChatID: chatID, Since: now})
				},
			}
			for name, read := range reads {
				msgs, err := read(0)
				if err != nil {
					t.Fatal(err)
				}
				var logs []int64
				for _, m := range msgs {
					logs = append(logs, m.LogID)
				}
				slices.Sort(logs)
				if !slices.Equal(logs, tc.logs) {
					t.Errorf("%s = %v, want %v", name, logs, tc.logs)
				}
				// Asking for a hidden chat by ID must not reach it either.
				msgs, err = read(200)
				if err != nil {
					t.Fatal(err)
				}
				if visible := slices.Contains(tc.chats, 200); (len(msgs) > 0) != visible {
					t.Errorf("%s of chat 200 returned %d messages, visible = %v", name, len(msgs), visible)
				}
			}

			status, err := tc.st.SyncStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var maxLogID int64
			if len(tc.logs) > 0 {
				maxLogID = tc.logs[len(tc.logs)-1]
			}
			if status.ChatCount != int64(len(tc.chats)) || status.MessageCount != int64(len(tc.logs)) ||
				status.MaxLogID != maxLogID || status.OldestAt != tc.oldest || status.NewestAt != tc.newest {
				t.Errorf("SyncStatus = %+v", status)
			}
			// It moves with every chat's messages, so a limited view omits it.
			if (status.LastSyncedAt == "") != tc.st.Limited() {
				t.Errorf("LastSyncedAt = %q, limited = %v", status.LastSyncedAt, tc.st.Limited())
			}
			// The agent resumes from the cursor, so it must keep covering every chat.
			if cur, err := tc.st.Cursor(ctx); err != nil || cur.MaxLogID != 5 || cur.MessageCount != 5 {
				t.Errorf("Cursor = %+v, %v", cur, err)
			}
		})
	}
}

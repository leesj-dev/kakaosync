package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"kakaosync/internal/ingest"
	"kakaosync/internal/mcpserver"
	"kakaosync/internal/oauth"
	"kakaosync/internal/store"
)

const version = "0.1.0"

func main() {
	var (
		dbPath       = flag.String("db", envOr("KAKAOSYNC_DB", "kakaosync.db"), "SQLite database path")
		ingestAddr   = flag.String("ingest-addr", envOr("KAKAOSYNC_INGEST_ADDR", "127.0.0.1:8787"), "Private ingest listener address (bind to Tailscale/LAN IP)")
		ingestToken  = flag.String("ingest-token", os.Getenv("KAKAOSYNC_INGEST_TOKEN"), "Bearer token for /ingest/* endpoints")
		mcpAddr      = flag.String("mcp-addr", envOr("KAKAOSYNC_MCP_ADDR", "127.0.0.1:8788"), "MCP/OAuth HTTP listener address (put behind Cloudflare Tunnel or Tailscale Funnel)")
		mcpToken     = flag.String("mcp-token", os.Getenv("KAKAOSYNC_MCP_TOKEN"), "Optional static bearer token for MCP endpoint")
		publicURL    = flag.String("public-url", os.Getenv("KAKAOSYNC_PUBLIC_URL"), "Public HTTPS base URL for OAuth metadata (enables OAuth when set)")
		googleID     = flag.String("google-client-id", os.Getenv("KAKAOSYNC_GOOGLE_CLIENT_ID"), "Google OAuth client ID")
		googleSecret = flag.String("google-client-secret", os.Getenv("KAKAOSYNC_GOOGLE_CLIENT_SECRET"), "Google OAuth client secret")
		allowedCSV   = flag.String("allowed-emails", os.Getenv("KAKAOSYNC_ALLOWED_EMAILS"), "Comma-separated Google email allowlist for OAuth")
		redirectsCSV = flag.String("allowed-redirect-uris", os.Getenv("KAKAOSYNC_ALLOWED_REDIRECT_URIS"), "Optional comma-separated OAuth redirect URI allowlist (defaults to Claude/ChatGPT)")
		chatsCSV     = flag.String("allowed-chats", os.Getenv("KAKAOSYNC_ALLOWED_CHATS"), "Comma-separated chat IDs the MCP tools may read (defaults to all chats)")
	)
	flag.Parse()

	allowedChats, err := parseChatIDs(*chatsCSV)
	if err != nil {
		log.Fatalf("--allowed-chats / KAKAOSYNC_ALLOWED_CHATS: %v", err)
	}

	st, err := store.Open(*dbPath)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	if strings.TrimSpace(*ingestToken) == "" && !isLoopbackBind(*ingestAddr) {
		log.Fatal("refusing non-loopback --ingest-addr without --ingest-token / KAKAOSYNC_INGEST_TOKEN")
	}

	// Only MCP reads are limited; the agent keeps syncing every chat.
	mcpStore := st
	if allowedChats != nil {
		mcpStore = st.OnlyChats(allowedChats)
		log.Printf("MCP tools limited to %d chats", len(allowedChats))
	} else {
		log.Printf("MCP tools can read every chat (set --allowed-chats to limit them)")
	}

	var gw *oauth.Gateway
	if strings.TrimSpace(*publicURL) != "" {
		gw, err = oauth.New(oauth.Options{
			PublicURL:           *publicURL,
			GoogleClientID:      *googleID,
			GoogleClientSecret:  *googleSecret,
			AllowedEmails:       splitCSV(*allowedCSV),
			AllowedRedirectURIs: splitCSV(*redirectsCSV),
			Store:               st,
		})
		if err != nil {
			log.Fatalf("init oauth gateway: %v", err)
		}
		log.Printf("OAuth 2.1 enabled for public URL %s", *publicURL)
	} else {
		log.Printf("OAuth disabled (set --public-url to enable Google OIDC gateway)")
		if strings.TrimSpace(*mcpToken) == "" && !isLoopbackBind(*mcpAddr) {
			log.Fatal("refusing non-loopback --mcp-addr without --mcp-token or OAuth")
		}
	}

	ingestSrv := &http.Server{
		Addr:              *ingestAddr,
		Handler:           ingest.New(st, *ingestToken).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	mcpSrv := &http.Server{
		Addr: *mcpAddr,
		Handler: mcpserver.HTTPHandler(mcpserver.Options{
			Store:       mcpStore,
			Version:     version,
			StaticToken: *mcpToken,
			OAuth:       gw,
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	startServer := func(name string, srv *http.Server) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			log.Printf("%s listening on %s", name, srv.Addr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}
	startServer("ingest", ingestSrv)
	startServer("mcp", mcpSrv)

	select {
	case <-ctx.Done():
		log.Printf("shutting down...")
	case err := <-errCh:
		log.Printf("server error: %v", err)
		stop()
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = ingestSrv.Shutdown(shutCtx)
	_ = mcpSrv.Shutdown(shutCtx)
	wg.Wait()
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func splitCSV(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// parseChatIDs reads a comma-separated list of chat IDs; nil means no limit.
// A list with anything else in it is an error, so a typo cannot widen access.
func parseChatIDs(raw string) ([]int64, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var ids []int64
	for _, part := range splitCSV(raw) {
		id, err := strconv.ParseInt(part, 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("%q is not a chat ID", part)
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, errors.New("no chat IDs in the list")
	}
	return ids, nil
}

func isLoopbackBind(addr string) bool {
	return strings.HasPrefix(addr, "127.0.0.1:") ||
		strings.HasPrefix(addr, "localhost:") ||
		strings.HasPrefix(addr, "[::1]:")
}

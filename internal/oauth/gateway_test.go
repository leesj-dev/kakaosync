package oauth

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"kakaosync/internal/store"
)

func TestFullOAuthPKCEFlowWithMockOIDC(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	now := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)

	var oidcSrv *httptest.Server
	var lastNonce string
	oidcEmail := "owner@example.com"

	oidcMux := http.NewServeMux()
	oidcMux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"issuer":                 oidcSrv.URL,
			"authorization_endpoint": oidcSrv.URL + "/auth",
			"token_endpoint":         oidcSrv.URL + "/token",
			"jwks_uri":               oidcSrv.URL + "/jwks",
		})
	})
	oidcMux.HandleFunc("GET /jwks", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"keys": []map[string]string{{
				"kty": "RSA",
				"alg": "RS256",
				"kid": "k1",
				"n":   base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
			}},
		})
	})
	oidcMux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		idTok := signTestJWT(t, priv, map[string]any{
			"iss":            oidcSrv.URL,
			"aud":            "google-cid",
			"sub":            "sub-123",
			"email":          oidcEmail,
			"email_verified": true,
			"nonce":          lastNonce,
			"iat":            now.Unix(),
			"exp":            now.Add(time.Hour).Unix(),
		})
		writeJSON(w, http.StatusOK, map[string]string{"id_token": idTok})
	})
	oidcSrv = httptest.NewServer(oidcMux)
	defer oidcSrv.Close()

	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	gw, err := New(Options{
		PublicURL:          "http://127.0.0.1:9999",
		GoogleClientID:     "google-cid",
		GoogleClientSecret: "google-secret",
		AllowedEmails:      []string{"owner@example.com"},
		OIDCIssuer:         oidcSrv.URL,
		Store:              st,
		Now:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("new gateway: %v", err)
	}

	mcpHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("mcp-ok"))
	})
	h := gw.Handler(mcpHandler, "static-admin-token")

	// 1. Metadata endpoints exist (root and /mcp)
	for _, path := range []string{
		"/.well-known/oauth-protected-resource",
		"/.well-known/oauth-protected-resource/mcp",
		"/.well-known/oauth-authorization-server",
		"/.well-known/openid-configuration/mcp",
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9999"+path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("metadata %s got %d", path, rec.Code)
		}
		if strings.Contains(path, "authorization-server") && !strings.Contains(rec.Body.String(), `"authorization_response_iss_parameter_supported":true`) {
			t.Fatalf("metadata %s missing RFC 9207 flag: %s", path, rec.Body.String())
		}
	}

	// 2. Reject non-allowlisted host header (DNS rebinding guard)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://evil.example/mcp", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for evil host, got %d", rec.Code)
	}

	// 3. Reject non-allowlisted redirect URI on DCR
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:9999/oauth/register", bytes.NewBufferString(`{"redirect_uris":["https://evil.example/cb"]}`))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for disallowed redirect, got %d", rec.Code)
	}

	// 4. Register Claude callback client
	cbURI := "https://claude.ai/api/mcp/auth_callback"
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:9999/oauth/register", bytes.NewBufferString(`{"client_name":"Claude","redirect_uris":["`+cbURI+`"]}`))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("register got %d: %s", rec.Code, rec.Body.String())
	}
	var reg struct {
		ClientID string `json:"client_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &reg); err != nil || reg.ClientID == "" {
		t.Fatalf("bad register response: %s", rec.Body.String())
	}

	// 5. Start /oauth/authorize with PKCE S256
	verifier := "super-secret-pkce-verifier-01234567890123456789"
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])
	authPath := "/oauth/authorize?response_type=code&client_id=" + url.QueryEscape(reg.ClientID) +
		"&redirect_uri=" + url.QueryEscape(cbURI) +
		"&code_challenge=" + url.QueryEscape(challenge) +
		"&code_challenge_method=S256&state=client-state&scope=mcp:read+offline_access"

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9999"+authPath, nil))
	if rec.Code != http.StatusFound {
		t.Fatalf("authorize got %d: %s", rec.Code, rec.Body.String())
	}
	loc, _ := url.Parse(rec.Header().Get("Location"))
	upstreamState := loc.Query().Get("state")
	lastNonce = loc.Query().Get("nonce")
	cookies := rec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatal("expected state binding cookie")
	}

	// 6. Complete /oauth/callback with valid cookie
	rec = httptest.NewRecorder()
	cbReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9999/oauth/callback?state="+url.QueryEscape(upstreamState)+"&code=google-code", nil)
	cbReq.AddCookie(cookies[0])
	h.ServeHTTP(rec, cbReq)
	if rec.Code != http.StatusFound {
		t.Fatalf("callback got %d: %s", rec.Code, rec.Body.String())
	}
	cbLoc, _ := url.Parse(rec.Header().Get("Location"))
	if cbLoc.Query().Get("state") != "client-state" {
		t.Fatalf("state mismatch: %s", cbLoc.String())
	}
	if cbLoc.Query().Get("iss") != "http://127.0.0.1:9999" {
		t.Fatalf("missing or wrong RFC 9207 iss param: %s", cbLoc.String())
	}
	authCode := cbLoc.Query().Get("code")

	// 7. Exchange code for access + refresh tokens
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {authCode},
		"client_id":     {reg.ClientID},
		"redirect_uri":  {cbURI},
		"code_verifier": {verifier},
	}
	rec = httptest.NewRecorder()
	tokReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:9999/oauth/token", strings.NewReader(form.Encode()))
	h.ServeHTTP(rec, tokReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("token got %d: %s", rec.Code, rec.Body.String())
	}
	var tokResp struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &tokResp); err != nil || tokResp.AccessToken == "" || tokResp.RefreshToken == "" {
		t.Fatalf("bad token response: %s", rec.Body.String())
	}

	// 8. Access MCP with issued bearer token
	rec = httptest.NewRecorder()
	mcpReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:9999/mcp", nil)
	mcpReq.Header.Set("Authorization", "Bearer "+tokResp.AccessToken)
	h.ServeHTTP(rec, mcpReq)
	if rec.Code != http.StatusOK || rec.Body.String() != "mcp-ok" {
		t.Fatalf("mcp got %d: %s", rec.Code, rec.Body.String())
	}

	// 9. Rotate refresh token
	rform := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {tokResp.RefreshToken},
		"client_id":     {reg.ClientID},
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "http://127.0.0.1:9999/oauth/token", strings.NewReader(rform.Encode())))
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh got %d: %s", rec.Code, rec.Body.String())
	}

	// 10. Static token still works for local admin calls
	rec = httptest.NewRecorder()
	mcpReq = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:9999/mcp", nil)
	mcpReq.Header.Set("Authorization", "Bearer static-admin-token")
	h.ServeHTTP(rec, mcpReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("static token got %d", rec.Code)
	}
}

func newTestGateway(t *testing.T, publicURL string) (*Gateway, *store.Store, http.Handler) {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	gw, err := New(Options{
		PublicURL: publicURL, GoogleClientID: "id", GoogleClientSecret: "secret",
		AllowedEmails: []string{"Owner@example.com"}, Store: st,
	})
	if err != nil {
		t.Fatal(err)
	}
	return gw, st, gw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}), "")
}

func TestTokensAreCheckedAgainstCurrentConfiguration(t *testing.T) {
	const public = "https://mcp.example.com/kakaomcp"
	_, st, h := newTestGateway(t, public)
	expires := time.Now().Add(time.Hour).Unix()
	for name, tc := range map[string]struct {
		token store.OAuthToken
		want  int
	}{
		"valid":              {store.OAuthToken{Email: "owner@example.com", Scope: "mcp:read offline_access", Resource: public + "/mcp"}, http.StatusOK},
		"no resource":        {store.OAuthToken{Email: "owner@example.com", Scope: "mcp:read"}, http.StatusOK},
		"base resource":      {store.OAuthToken{Email: "owner@example.com", Scope: "mcp:read", Resource: public + "/"}, http.StatusOK},
		"email removed":      {store.OAuthToken{Email: "former@example.com", Scope: "mcp:read"}, http.StatusUnauthorized},
		"no read scope":      {store.OAuthToken{Email: "owner@example.com", Scope: "offline_access"}, http.StatusUnauthorized},
		"another resource":   {store.OAuthToken{Email: "owner@example.com", Scope: "mcp:read", Resource: "https://other.example.com"}, http.StatusUnauthorized},
		"refresh token used": {store.OAuthToken{Kind: "refresh", Email: "owner@example.com", Scope: "mcp:read"}, http.StatusUnauthorized},
	} {
		if tc.token.Kind == "" {
			tc.token.Kind = "access"
		}
		tc.token.ExpiresAt = expires
		if err := st.SaveOAuthToken(t.Context(), name, tc.token); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, public+"/mcp", nil)
		req.Header.Set("Authorization", "Bearer "+name)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s: got %d, want %d", name, rec.Code, tc.want)
		}
	}
}

func TestRefreshIsRefusedForRemovedEmail(t *testing.T) {
	_, st, h := newTestGateway(t, "https://mcp.example.com")
	if err := st.SaveOAuthToken(t.Context(), "rt", store.OAuthToken{
		Kind: "refresh", ClientID: "c", Email: "former@example.com", Scope: "mcp:read offline_access",
		ExpiresAt: time.Now().Add(time.Hour).Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	form := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {"rt"}, "client_id": {"c"}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "https://mcp.example.com/oauth/token", strings.NewReader(form.Encode())))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_grant") {
		t.Fatalf("got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestRegistrationFloodDoesNotLockOutNewClients(t *testing.T) {
	gw, st, h := newTestGateway(t, "https://mcp.example.com")
	register := func() (int, string) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "https://mcp.example.com/oauth/register",
			strings.NewReader(`{"redirect_uris":["https://claude.ai/api/mcp/auth_callback"]}`)))
		var body struct {
			ClientID string `json:"client_id"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return rec.Code, body.ClientID
	}
	_, owner := register()
	if err := st.SaveOAuthToken(t.Context(), "rt", store.OAuthToken{Kind: "refresh", ClientID: owner, ExpiresAt: time.Now().Add(time.Hour).Unix()}); err != nil {
		t.Fatal(err)
	}
	for i := range gw.maxClients + 20 {
		if code, _ := register(); code != http.StatusCreated {
			t.Fatalf("registration %d got %d", i, code)
		}
	}
	if c, err := st.GetOAuthClient(t.Context(), owner); err != nil || c == nil {
		t.Fatalf("the client in use was evicted (err=%v)", err)
	}
}

func TestNormalizeScopeAlwaysGrantsRead(t *testing.T) {
	for in, want := range map[string]string{
		"": "mcp:read", "mcp:read": "mcp:read", "unknown": "mcp:read",
		"offline_access": "mcp:read offline_access", "offline_access mcp:read": "mcp:read offline_access",
	} {
		if got := normalizeScope(in); got != want {
			t.Errorf("normalizeScope(%q) = %q, want %q", in, got, want)
		}
	}
}

func signTestJWT(t *testing.T, priv *rsa.PrivateKey, claims map[string]any) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": "k1"})
	payJSON, _ := json.Marshal(claims)
	input := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(payJSON)
	sum := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

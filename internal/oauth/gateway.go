package oauth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"kakaosync/internal/store"
)

// DefaultRedirectURIs covers Claude and ChatGPT remote MCP OAuth callbacks.
var DefaultRedirectURIs = []string{
	"https://claude.ai/api/mcp/auth_callback",
	"https://claude.com/api/mcp/auth_callback",
	"https://chatgpt.com/connector_platform_oauth_redirect",
}

const (
	defaultAccessTTL  = 1 * time.Hour
	defaultRefreshTTL = 30 * 24 * time.Hour
	defaultCodeTTL    = 5 * time.Minute
	defaultReqTTL     = 10 * time.Minute
	defaultMaxClients = 200
	maxOAuthBodyBytes = 64 << 10
	oauthCookieName   = "kakaosync_oauth"
	scopeMCPRead      = "mcp:read"
	scopeOffline      = "offline_access"
)

// Options configures the OAuth 2.1 gateway protecting the remote MCP endpoint.
type Options struct {
	PublicURL           string
	GoogleClientID      string
	GoogleClientSecret  string
	AllowedEmails       []string
	AllowedRedirectURIs []string
	OIDCIssuer          string
	Store               *store.Store
	HTTPClient          *http.Client
	Now                 func() time.Time
}

// Gateway serves OAuth metadata, Dynamic Client Registration, Google OIDC
// authorization delegation, token issuance/rotation, and Bearer validation.
type Gateway struct {
	publicURL     string
	origin        string
	basePath      string
	publicHost    string
	publicPort    string
	isHTTPS       bool
	allowedEmails map[string]struct{}
	allowedRedirs map[string]struct{}
	store         *store.Store
	oidc          *oidcClient
	now           func() time.Time
	accessTTL     time.Duration
	refreshTTL    time.Duration
	codeTTL       time.Duration
	reqTTL        time.Duration
	maxClients    int
}

// New validates opts and returns an OAuth Gateway.
func New(opts Options) (*Gateway, error) {
	pub := strings.TrimRight(strings.TrimSpace(opts.PublicURL), "/")
	u, err := url.Parse(pub)
	if err != nil || u.Host == "" {
		return nil, errors.New("oauth: invalid public_url")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && (scheme != "http" || !isLoopbackHost(u.Hostname())) {
		return nil, errors.New("oauth: public_url must use https (or http on loopback)")
	}
	if opts.Store == nil {
		return nil, errors.New("oauth: store is required")
	}
	if strings.TrimSpace(opts.GoogleClientID) == "" || strings.TrimSpace(opts.GoogleClientSecret) == "" {
		return nil, errors.New("oauth: google client id and secret are required")
	}
	emails := make(map[string]struct{}, len(opts.AllowedEmails))
	for _, raw := range opts.AllowedEmails {
		if e := strings.ToLower(strings.TrimSpace(raw)); e != "" {
			emails[e] = struct{}{}
		}
	}
	if len(emails) == 0 {
		return nil, errors.New("oauth: at least one allowed email is required")
	}

	redirList := opts.AllowedRedirectURIs
	if len(redirList) == 0 {
		redirList = DefaultRedirectURIs
	}
	redirs := make(map[string]struct{}, len(redirList))
	for _, r := range redirList {
		redirs[strings.TrimSpace(r)] = struct{}{}
	}

	now := opts.Now
	if now == nil {
		now = time.Now
	}

	basePath := strings.TrimRight(u.Path, "/")
	if basePath == "/" {
		basePath = ""
	}
	origin := u.Scheme + "://" + u.Host

	return &Gateway{
		publicURL:     pub,
		origin:        origin,
		basePath:      basePath,
		publicHost:    strings.ToLower(u.Hostname()),
		publicPort:    u.Port(),
		isHTTPS:       scheme == "https",
		allowedEmails: emails,
		allowedRedirs: redirs,
		store:         opts.Store,
		oidc:          newOIDCClient(opts.OIDCIssuer, opts.GoogleClientID, opts.GoogleClientSecret, opts.HTTPClient, now),
		now:           now,
		accessTTL:     defaultAccessTTL,
		refreshTTL:    defaultRefreshTTL,
		codeTTL:       defaultCodeTTL,
		reqTTL:        defaultReqTTL,
		maxClients:    defaultMaxClients,
	}, nil
}

// Handler wraps mcpHandler with OAuth endpoints, Host-header protection, and
// Bearer validation (accepting issued OAuth access tokens or optional staticToken).
func (g *Gateway) Handler(mcpHandler http.Handler, staticToken string) http.Handler {
	mux := http.NewServeMux()
	// Register RFC 9728 / RFC 8414 path-inserted well-known routes (when basePath is set)
	// as well as root/prefix routes so both stripping and pass-through reverse proxies work.
	for _, p := range uniqueStrings([]string{
		"/.well-known/oauth-protected-resource",
		"/.well-known/oauth-protected-resource" + g.basePath,
		g.basePath + "/.well-known/oauth-protected-resource",
	}) {
		mux.HandleFunc("GET "+p, g.handleProtectedResource)
	}
	for _, p := range uniqueStrings([]string{
		"/.well-known/oauth-protected-resource/mcp",
		"/.well-known/oauth-protected-resource" + g.basePath + "/mcp",
		g.basePath + "/.well-known/oauth-protected-resource/mcp",
	}) {
		mux.HandleFunc("GET "+p, g.handleProtectedResourceMCP)
	}
	for _, p := range uniqueStrings([]string{
		"/.well-known/oauth-authorization-server",
		"/.well-known/oauth-authorization-server/mcp",
		"/.well-known/oauth-authorization-server" + g.basePath,
		"/.well-known/oauth-authorization-server" + g.basePath + "/mcp",
		g.basePath + "/.well-known/oauth-authorization-server",
		g.basePath + "/.well-known/oauth-authorization-server/mcp",
		"/.well-known/openid-configuration",
		"/.well-known/openid-configuration/mcp",
		"/.well-known/openid-configuration" + g.basePath,
		"/.well-known/openid-configuration" + g.basePath + "/mcp",
		g.basePath + "/.well-known/openid-configuration",
		g.basePath + "/.well-known/openid-configuration/mcp",
	}) {
		mux.HandleFunc("GET "+p, g.handleAuthServerMetadata)
	}
	for _, pfx := range uniqueStrings([]string{"", g.basePath}) {
		mux.HandleFunc("POST "+pfx+"/oauth/register", g.handleRegister)
		mux.HandleFunc("GET "+pfx+"/oauth/authorize", g.handleAuthorize)
		mux.HandleFunc("GET "+pfx+"/oauth/callback", g.handleCallback)
		mux.HandleFunc("POST "+pfx+"/oauth/token", g.handleToken)
		mux.HandleFunc("GET "+pfx+"/healthz", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		})
	}
	mux.Handle("/", g.protectMCP(mcpHandler, staticToken))

	return g.checkHost(logOAuth(mux))
}

func uniqueStrings(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func logOAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Printf("oauth/mcp %s %s -> %d", r.Method, r.URL.Path, rec.status)
	})
}

func (g *Gateway) checkHost(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := strings.ToLower(r.Host)
		hostname, port, err := net.SplitHostPort(host)
		if err != nil {
			hostname = host
			port = ""
		}
		if isLoopbackHost(hostname) {
			next.ServeHTTP(w, r)
			return
		}
		if hostname == g.publicHost && (port == "" || port == g.publicPort || (g.isHTTPS && port == "443")) {
			next.ServeHTTP(w, r)
			return
		}
		http.Error(w, "Forbidden Host", http.StatusForbidden)
	})
}

func (g *Gateway) protectMCP(next http.Handler, staticToken string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := parseBearer(r.Header.Get("Authorization"))
		if token == "" {
			g.challenge(w, r.URL.Path)
			return
		}
		if staticToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(staticToken)) == 1 {
			next.ServeHTTP(w, r)
			return
		}
		tok, err := g.store.GetOAuthToken(r.Context(), token, "access", g.now().Unix())
		if err != nil || tok == nil || !g.authorized(tok) {
			g.challenge(w, r.URL.Path)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// authorized checks a live token against the current configuration, so removing
// an email from the allowlist also ends the sessions it already has.
func (g *Gateway) authorized(tok *store.OAuthToken) bool {
	return g.emailAllowed(tok.Email) &&
		slices.Contains(strings.Fields(tok.Scope), scopeMCPRead) &&
		g.validResource(tok.Resource)
}

func (g *Gateway) emailAllowed(email string) bool {
	_, ok := g.allowedEmails[strings.ToLower(email)]
	return ok
}

// validResource reports whether an RFC 8707 resource indicator names this
// server. Clients may leave it out.
func (g *Gateway) validResource(resource string) bool {
	switch strings.TrimRight(resource, "/") {
	case "", g.publicURL, g.publicURL + "/mcp":
		return true
	}
	return false
}

func (g *Gateway) challenge(w http.ResponseWriter, path string) {
	meta := g.origin + "/.well-known/oauth-protected-resource" + g.basePath
	if path == "/mcp" || (g.basePath != "" && path == g.basePath+"/mcp") {
		meta += "/mcp"
	}
	w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata="%s", scope="%s"`, meta, scopeMCPRead))
	http.Error(w, "Unauthorized", http.StatusUnauthorized)
}

func (g *Gateway) handleProtectedResource(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"resource":                 g.publicURL,
		"authorization_servers":    []string{g.publicURL},
		"scopes_supported":         []string{scopeMCPRead, scopeOffline},
		"bearer_methods_supported": []string{"header"},
	})
}

func (g *Gateway) handleProtectedResourceMCP(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"resource":                 g.publicURL + "/mcp",
		"authorization_servers":    []string{g.publicURL},
		"scopes_supported":         []string{scopeMCPRead, scopeOffline},
		"bearer_methods_supported": []string{"header"},
	})
}

func (g *Gateway) handleAuthServerMetadata(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"issuer":                                g.publicURL,
		"authorization_endpoint":                g.publicURL + "/oauth/authorize",
		"token_endpoint":                        g.publicURL + "/oauth/token",
		"registration_endpoint":                 g.publicURL + "/oauth/register",
		"response_types_supported":              []string{"code"},
		"grant_types_supported":                 []string{"authorization_code", "refresh_token"},
		"code_challenge_methods_supported":      []string{"S256"},
		"token_endpoint_auth_methods_supported": []string{"none"},
		"scopes_supported":                      []string{scopeMCPRead, scopeOffline},
		// RFC 9207: ChatGPT only uses its fixed connector_platform_oauth_redirect
		// callback when this is advertised (otherwise it registers a dynamic per-connection URI).
		"authorization_response_iss_parameter_supported": true,
	})
}

func (g *Gateway) handleRegister(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxOAuthBodyBytes)
	var req struct {
		ClientName   string   `json:"client_name"`
		RedirectURIs []string `json:"redirect_uris"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeOAuthErr(w, http.StatusBadRequest, "invalid_client_metadata", "invalid JSON")
		return
	}
	if len(req.RedirectURIs) == 0 || len(req.RedirectURIs) > 10 {
		writeOAuthErr(w, http.StatusBadRequest, "invalid_redirect_uri", "1..10 redirect_uris required")
		return
	}
	for _, uri := range req.RedirectURIs {
		if _, ok := g.allowedRedirs[uri]; !ok {
			log.Printf("oauth register rejected redirect_uri=%q", uri)
			writeOAuthErr(w, http.StatusBadRequest, "invalid_redirect_uri", "redirect_uri not allowlisted")
			return
		}
	}
	clientID, err := randToken(24)
	if err != nil {
		writeOAuthErr(w, http.StatusInternalServerError, "server_error", "random failure")
		return
	}
	err = g.store.SaveOAuthClient(r.Context(), store.OAuthClient{
		ClientID:     clientID,
		ClientName:   strings.TrimSpace(req.ClientName),
		RedirectURIs: req.RedirectURIs,
		CreatedAt:    g.now().Unix(),
	}, g.maxClients)
	if errors.Is(err, store.ErrClientLimit) {
		writeOAuthErr(w, http.StatusTooManyRequests, "server_error", "client limit reached")
		return
	}
	if err != nil {
		writeOAuthErr(w, http.StatusInternalServerError, "server_error", "failed to save client")
		return
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"client_id":                  clientID,
		"client_name":                strings.TrimSpace(req.ClientName),
		"redirect_uris":              req.RedirectURIs,
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"response_types":             []string{"code"},
		"token_endpoint_auth_method": "none",
	})
}

func (g *Gateway) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	clientID := q.Get("client_id")
	redirectURI := q.Get("redirect_uri")
	challenge := q.Get("code_challenge")
	method := q.Get("code_challenge_method")
	if q.Get("response_type") != "code" || clientID == "" || redirectURI == "" || challenge == "" || method != "S256" {
		http.Error(w, "invalid authorization request (requires response_type=code and PKCE S256)", http.StatusBadRequest)
		return
	}
	client, err := g.store.GetOAuthClient(r.Context(), clientID)
	if err != nil || client == nil || !slices.Contains(client.RedirectURIs, redirectURI) {
		http.Error(w, "unknown client or redirect_uri", http.StatusBadRequest)
		return
	}
	if !g.validResource(q.Get("resource")) {
		http.Error(w, "resource does not name this server", http.StatusBadRequest)
		return
	}
	// Anyone can start an authorization, so drop abandoned ones here as well.
	if err := g.store.PruneExpiredOAuth(r.Context(), g.now().Unix()); err != nil {
		log.Printf("oauth prune: %v", err)
	}

	state, err := randToken(32)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	nonce, err := randToken(32)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	scope := normalizeScope(q.Get("scope"))
	if err := g.store.SaveAuthRequest(r.Context(), state, store.OAuthAuthRequest{
		ClientID:            clientID,
		RedirectURI:         redirectURI,
		ClientState:         q.Get("state"),
		CodeChallenge:       challenge,
		CodeChallengeMethod: method,
		Scope:               scope,
		NonceHash:           store.HashSecret(nonce),
		Resource:            q.Get("resource"),
		ExpiresAt:           g.now().Add(g.reqTTL).Unix(),
	}); err != nil {
		http.Error(w, "failed to persist auth request", http.StatusInternalServerError)
		return
	}

	// Bind the browser session to the state so CSRF login-swap attacks fail.
	http.SetCookie(w, &http.Cookie{
		Name:     oauthCookieName,
		Value:    store.HashSecret(state),
		Path:     g.basePath + "/oauth/callback",
		MaxAge:   int(g.reqTTL.Seconds()),
		HttpOnly: true,
		Secure:   g.isHTTPS,
		SameSite: http.SameSiteLaxMode,
	})

	dest, err := g.oidc.authURL(r.Context(), g.publicURL+"/oauth/callback", state, nonce)
	if err != nil {
		http.Error(w, "upstream OIDC unavailable", http.StatusBadGateway)
		return
	}
	http.Redirect(w, r, dest, http.StatusFound)
}

func (g *Gateway) handleCallback(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Get("error") != "" {
		http.Error(w, "upstream auth error: "+q.Get("error"), http.StatusBadRequest)
		return
	}
	state := q.Get("state")
	code := q.Get("code")
	if state == "" || code == "" {
		http.Error(w, "missing state or code", http.StatusBadRequest)
		return
	}
	cookie, err := r.Cookie(oauthCookieName)
	if err != nil || subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(store.HashSecret(state))) != 1 {
		http.Error(w, "invalid OAuth session cookie", http.StatusBadRequest)
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     oauthCookieName,
		Value:    "",
		Path:     g.basePath + "/oauth/callback",
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   g.isHTTPS,
		SameSite: http.SameSiteLaxMode,
	})

	authReq, err := g.store.ConsumeAuthRequest(r.Context(), state, g.now().Unix())
	if err != nil || authReq == nil {
		http.Error(w, "expired or unknown authorization request", http.StatusBadRequest)
		return
	}

	ident, err := g.oidc.exchangeAndVerify(r.Context(), code, g.publicURL+"/oauth/callback", authReq.NonceHash)
	if err != nil {
		http.Error(w, "identity verification failed", http.StatusUnauthorized)
		return
	}
	if !g.emailAllowed(ident.Email) {
		http.Error(w, "account not authorized", http.StatusForbidden)
		return
	}

	authCode, err := randToken(32)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if err := g.store.SaveAuthCode(r.Context(), authCode, store.OAuthAuthCode{
		ClientID:            authReq.ClientID,
		RedirectURI:         authReq.RedirectURI,
		CodeChallenge:       authReq.CodeChallenge,
		CodeChallengeMethod: authReq.CodeChallengeMethod,
		Scope:               authReq.Scope,
		Email:               ident.Email,
		Subject:             ident.Subject,
		Resource:            authReq.Resource,
		ExpiresAt:           g.now().Add(g.codeTTL).Unix(),
	}); err != nil {
		http.Error(w, "failed to save auth code", http.StatusInternalServerError)
		return
	}

	u, err := url.Parse(authReq.RedirectURI)
	if err != nil {
		http.Error(w, "invalid redirect URI", http.StatusInternalServerError)
		return
	}
	rq := u.Query()
	rq.Set("code", authCode)
	if authReq.ClientState != "" {
		rq.Set("state", authReq.ClientState)
	}
	rq.Set("iss", g.publicURL)
	u.RawQuery = rq.Encode()
	http.Redirect(w, r, u.String(), http.StatusFound)
}

func (g *Gateway) handleToken(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxOAuthBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeOAuthErr(w, http.StatusBadRequest, "invalid_request", "failed to read body")
		return
	}
	form, err := url.ParseQuery(string(raw))
	if err != nil {
		writeOAuthErr(w, http.StatusBadRequest, "invalid_request", "invalid form body")
		return
	}

	now := g.now()
	_ = g.store.PruneExpiredOAuth(r.Context(), now.Unix())

	switch form.Get("grant_type") {
	case "authorization_code":
		code := form.Get("code")
		clientID := form.Get("client_id")
		redirectURI := form.Get("redirect_uri")
		verifier := form.Get("code_verifier")
		if code == "" || clientID == "" || redirectURI == "" || verifier == "" {
			writeOAuthErr(w, http.StatusBadRequest, "invalid_request", "missing parameters")
			return
		}
		ac, err := g.store.ConsumeAuthCode(r.Context(), code, now.Unix())
		if err != nil || ac == nil {
			writeOAuthErr(w, http.StatusBadRequest, "invalid_grant", "invalid or expired code")
			return
		}
		if ac.ClientID != clientID || ac.RedirectURI != redirectURI || !verifyPKCE(verifier, ac.CodeChallenge) {
			writeOAuthErr(w, http.StatusBadRequest, "invalid_grant", "PKCE or client mismatch")
			return
		}
		g.issueTokens(w, r, ac.ClientID, ac.Scope, ac.Email, ac.Subject, ac.Resource, now)

	case "refresh_token":
		rtRaw := form.Get("refresh_token")
		clientID := form.Get("client_id")
		if rtRaw == "" {
			writeOAuthErr(w, http.StatusBadRequest, "invalid_request", "missing refresh_token")
			return
		}
		rt, err := g.store.ConsumeRefreshToken(r.Context(), rtRaw, now.Unix())
		if err != nil || rt == nil {
			writeOAuthErr(w, http.StatusBadRequest, "invalid_grant", "invalid or expired refresh token")
			return
		}
		if clientID != "" && rt.ClientID != clientID {
			writeOAuthErr(w, http.StatusBadRequest, "invalid_grant", "client mismatch")
			return
		}
		if !g.emailAllowed(rt.Email) {
			writeOAuthErr(w, http.StatusBadRequest, "invalid_grant", "account no longer authorized")
			return
		}
		g.issueTokens(w, r, rt.ClientID, rt.Scope, rt.Email, rt.Subject, rt.Resource, now)

	default:
		writeOAuthErr(w, http.StatusBadRequest, "unsupported_grant_type", "unsupported grant_type")
	}
}

func (g *Gateway) issueTokens(w http.ResponseWriter, r *http.Request, clientID, scope, email, subject, resource string, now time.Time) {
	access, err := randToken(32)
	if err != nil {
		writeOAuthErr(w, http.StatusInternalServerError, "server_error", "random failure")
		return
	}
	nowUnix := now.Unix()
	if err := g.store.SaveOAuthToken(r.Context(), access, store.OAuthToken{
		Kind:      "access",
		ClientID:  clientID,
		Scope:     scope,
		Email:     email,
		Subject:   subject,
		Resource:  resource,
		ExpiresAt: now.Add(g.accessTTL).Unix(),
		CreatedAt: nowUnix,
	}); err != nil {
		writeOAuthErr(w, http.StatusInternalServerError, "server_error", "failed to save access token")
		return
	}

	resp := map[string]any{
		"access_token": access,
		"token_type":   "Bearer",
		"expires_in":   int(g.accessTTL.Seconds()),
		"scope":        scope,
	}

	if strings.Contains(" "+scope+" ", " "+scopeOffline+" ") {
		refresh, err := randToken(32)
		if err == nil {
			if err := g.store.SaveOAuthToken(r.Context(), refresh, store.OAuthToken{
				Kind:      "refresh",
				ClientID:  clientID,
				Scope:     scope,
				Email:     email,
				Subject:   subject,
				Resource:  resource,
				ExpiresAt: now.Add(g.refreshTTL).Unix(),
				CreatedAt: nowUnix,
			}); err == nil {
				resp["refresh_token"] = refresh
			}
		}
	}

	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, resp)
}

func verifyPKCE(verifier, challenge string) bool {
	sum := sha256.Sum256([]byte(verifier))
	got := base64.RawURLEncoding.EncodeToString(sum[:])
	return subtle.ConstantTimeCompare([]byte(got), []byte(challenge)) == 1
}

// normalizeScope always grants mcp:read, the only access this server has, and
// adds offline_access on request.
func normalizeScope(raw string) string {
	if slices.Contains(strings.Fields(raw), scopeOffline) {
		return scopeMCPRead + " " + scopeOffline
	}
	return scopeMCPRead
}

func randToken(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func parseBearer(header string) string {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(header[len(prefix):])
}

func isLoopbackHost(h string) bool {
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeOAuthErr(w http.ResponseWriter, status int, code, desc string) {
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, status, map[string]string{
		"error":             code,
		"error_description": desc,
	})
}

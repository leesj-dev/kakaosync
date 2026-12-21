package oauth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultGoogleIssuer is Google's OpenID Connect issuer.
	DefaultGoogleIssuer = "https://accounts.google.com"

	oidcCacheTTL     = time.Hour
	oidcClockSkew    = 60 * time.Second
	maxOIDCBodyBytes = 1 << 20
)

type oidcDiscovery struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type jwkSet struct {
	Keys []jwkKey `json:"keys"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type verifiedIdentity struct {
	Email         string
	EmailVerified bool
	Subject       string
}

type oidcClient struct {
	issuer       string
	clientID     string
	clientSecret string
	httpClient   *http.Client
	now          func() time.Time

	mu              sync.Mutex
	discovery       *oidcDiscovery
	discoveryExpiry time.Time
	keys            map[string]crypto.PublicKey
	keysExpiry      time.Time
}

func newOIDCClient(issuer, clientID, clientSecret string, httpClient *http.Client, now func() time.Time) *oidcClient {
	if strings.TrimSpace(issuer) == "" {
		issuer = DefaultGoogleIssuer
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	if now == nil {
		now = time.Now
	}
	return &oidcClient{
		issuer:       strings.TrimRight(strings.TrimSpace(issuer), "/"),
		clientID:     clientID,
		clientSecret: clientSecret,
		httpClient:   httpClient,
		now:          now,
	}
}

func (c *oidcClient) discover(ctx context.Context) (*oidcDiscovery, error) {
	c.mu.Lock()
	if c.discovery != nil && c.now().Before(c.discoveryExpiry) {
		doc := *c.discovery
		c.mu.Unlock()
		return &doc, nil
	}
	c.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.issuer+"/.well-known/openid-configuration", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch OIDC discovery: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OIDC discovery HTTP %d", resp.StatusCode)
	}
	var doc oidcDiscovery
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOIDCBodyBytes)).Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode OIDC discovery: %w", err)
	}
	if doc.AuthorizationEndpoint == "" || doc.TokenEndpoint == "" || doc.JWKSURI == "" {
		return nil, errors.New("incomplete OIDC discovery document")
	}

	c.mu.Lock()
	c.discovery = &doc
	c.discoveryExpiry = c.now().Add(oidcCacheTTL)
	c.mu.Unlock()
	return &doc, nil
}

func (c *oidcClient) authURL(ctx context.Context, redirectURI, state, nonce string) (string, error) {
	doc, err := c.discover(ctx)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(doc.AuthorizationEndpoint)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("response_type", "code")
	q.Set("client_id", c.clientID)
	q.Set("redirect_uri", redirectURI)
	q.Set("scope", "openid email")
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("prompt", "select_account")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (c *oidcClient) exchangeAndVerify(ctx context.Context, code, redirectURI, expectedNonceHash string) (*verifiedIdentity, error) {
	doc, err := c.discover(ctx)
	if err != nil {
		return nil, err
	}
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"client_id":     {c.clientID},
		"client_secret": {c.clientSecret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, doc.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("OIDC token exchange: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OIDC token endpoint HTTP %d", resp.StatusCode)
	}
	var tok struct {
		IDToken string `json:"id_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOIDCBodyBytes)).Decode(&tok); err != nil {
		return nil, fmt.Errorf("decode OIDC token response: %w", err)
	}
	if tok.IDToken == "" {
		return nil, errors.New("missing id_token in OIDC response")
	}
	return c.verifyIDToken(ctx, doc, tok.IDToken, expectedNonceHash)
}

func (c *oidcClient) fetchKeys(ctx context.Context, jwksURI string, force bool) (map[string]crypto.PublicKey, error) {
	c.mu.Lock()
	if !force && c.keys != nil && c.now().Before(c.keysExpiry) {
		out := c.keys
		c.mu.Unlock()
		return out, nil
	}
	c.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURI, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch JWKS: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("JWKS HTTP %d", resp.StatusCode)
	}
	var set jwkSet
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOIDCBodyBytes)).Decode(&set); err != nil {
		return nil, fmt.Errorf("decode JWKS: %w", err)
	}

	keys := make(map[string]crypto.PublicKey, len(set.Keys))
	for _, k := range set.Keys {
		pub, err := parseJWK(k)
		if err != nil {
			continue
		}
		keys[k.Kid] = pub
	}
	if len(keys) == 0 {
		return nil, errors.New("JWKS contained no usable keys")
	}

	c.mu.Lock()
	c.keys = keys
	c.keysExpiry = c.now().Add(oidcCacheTTL)
	c.mu.Unlock()
	return keys, nil
}

func parseJWK(k jwkKey) (crypto.PublicKey, error) {
	switch k.Kty {
	case "RSA":
		nb, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil {
			return nil, err
		}
		eb, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil {
			return nil, err
		}
		e := 0
		for _, b := range eb {
			e = e<<8 | int(b)
		}
		return &rsa.PublicKey{N: new(big.Int).SetBytes(nb), E: e}, nil
	case "EC":
		if k.Crv != "P-256" {
			return nil, errors.New("unsupported EC curve")
		}
		xb, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil {
			return nil, err
		}
		yb, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil {
			return nil, err
		}
		return &ecdsa.PublicKey{
			Curve: elliptic.P256(),
			X:     new(big.Int).SetBytes(xb),
			Y:     new(big.Int).SetBytes(yb),
		}, nil
	default:
		return nil, errors.New("unsupported key type")
	}
}

func (c *oidcClient) verifyIDToken(ctx context.Context, doc *oidcDiscovery, rawJWT, expectedNonceHash string) (*verifiedIdentity, error) {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return nil, errors.New("malformed JWT")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, errors.New("invalid JWT header encoding")
	}
	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(headerBytes, &hdr); err != nil {
		return nil, errors.New("invalid JWT header JSON")
	}
	if hdr.Alg != "RS256" && hdr.Alg != "ES256" {
		return nil, fmt.Errorf("unsupported JWT alg %q", hdr.Alg)
	}

	keys, err := c.fetchKeys(ctx, doc.JWKSURI, false)
	if err != nil {
		return nil, err
	}
	pub, ok := keys[hdr.Kid]
	if !ok {
		keys, err = c.fetchKeys(ctx, doc.JWKSURI, true)
		if err != nil {
			return nil, err
		}
		pub, ok = keys[hdr.Kid]
		if !ok {
			return nil, fmt.Errorf("unknown JWT kid %q", hdr.Kid)
		}
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, errors.New("invalid JWT signature encoding")
	}
	signingInput := parts[0] + "." + parts[1]
	digest := sha256.Sum256([]byte(signingInput))

	switch hdr.Alg {
	case "RS256":
		rsaPub, ok := pub.(*rsa.PublicKey)
		if !ok {
			return nil, errors.New("JWT kid is not RSA key")
		}
		if err := rsa.VerifyPKCS1v15(rsaPub, crypto.SHA256, digest[:], sig); err != nil {
			return nil, errors.New("invalid RSA signature")
		}
	case "ES256":
		ecPub, ok := pub.(*ecdsa.PublicKey)
		if !ok || len(sig) != 64 {
			return nil, errors.New("invalid ES256 key or signature")
		}
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		if !ecdsa.Verify(ecPub, digest[:], r, s) {
			return nil, errors.New("invalid ECDSA signature")
		}
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, errors.New("invalid JWT payload encoding")
	}
	var claims struct {
		Iss           string          `json:"iss"`
		Aud           json.RawMessage `json:"aud"`
		Exp           int64           `json:"exp"`
		Iat           int64           `json:"iat"`
		Nonce         string          `json:"nonce"`
		Sub           string          `json:"sub"`
		Email         string          `json:"email"`
		EmailVerified bool            `json:"email_verified"`
	}
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil, errors.New("invalid JWT claims")
	}

	iss := strings.TrimRight(claims.Iss, "/")
	if iss != c.issuer && iss != strings.TrimRight(doc.Issuer, "/") {
		return nil, fmt.Errorf("unexpected issuer %q", claims.Iss)
	}
	if !audienceContains(claims.Aud, c.clientID) {
		return nil, errors.New("invalid audience")
	}
	nowUnix := c.now().Unix()
	if claims.Exp <= nowUnix-int64(oidcClockSkew.Seconds()) {
		return nil, errors.New("ID token expired")
	}
	if expectedNonceHash != "" {
		gotSum := sha256.Sum256([]byte(claims.Nonce))
		gotHex := fmt.Sprintf("%x", gotSum[:])
		if subtle.ConstantTimeCompare([]byte(gotHex), []byte(expectedNonceHash)) != 1 {
			return nil, errors.New("nonce mismatch")
		}
	}
	if claims.Email == "" || !claims.EmailVerified {
		return nil, errors.New("email missing or not verified")
	}
	return &verifiedIdentity{
		Email:         strings.ToLower(strings.TrimSpace(claims.Email)),
		EmailVerified: claims.EmailVerified,
		Subject:       claims.Sub,
	}, nil
}

func audienceContains(raw json.RawMessage, want string) bool {
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return subtle.ConstantTimeCompare([]byte(single), []byte(want)) == 1
	}
	var many []string
	if err := json.Unmarshal(raw, &many); err == nil {
		for _, aud := range many {
			if subtle.ConstantTimeCompare([]byte(aud), []byte(want)) == 1 {
				return true
			}
		}
	}
	return false
}

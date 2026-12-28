// SPDX-License-Identifier: Apache-2.0

package jwt

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

// AccessClaims defines the Cohavora access JWT payload fields while keeping RegisteredClaims.
type AccessClaims struct {
	UserID        string `json:"UserID"`
	SessionID     string `json:"sid,omitempty"`
	DeviceID      string `json:"did,omitempty"`
	Platform      string `json:"plat,omitempty"`
	PlatformGroup string `json:"pg,omitempty"`
	TokenVersion  int64  `json:"ver,omitempty"`
	AuthEpoch     int64  `json:"ep,omitempty"`
	TokenType     string `json:"typ,omitempty"`
	IsGuest       bool   `json:"guest,omitempty"`
	Nickname      string `json:"nick,omitempty"`
	jwtv5.RegisteredClaims
}

// Options configures a JWT Manager with active and rotated signing secrets.
type Options struct {
	Secret          string
	PreviousSecrets []string
	Expires         time.Duration
}

// Manager issues and verifies HS256 access tokens and opaque refresh token hashes.
type Manager struct {
	secret          string
	previousSecrets []string
	expires         time.Duration
}

// NewManager creates a Manager using opts, filtering blank or duplicate fallback keys.
func NewManager(opts Options) *Manager {
	exp := opts.Expires
	if exp <= 0 {
		exp = 2 * time.Hour
	}
	seen := map[string]struct{}{opts.Secret: {}}
	prev := make([]string, 0, len(opts.PreviousSecrets))
	for _, s := range opts.PreviousSecrets {
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		prev = append(prev, s)
	}
	return &Manager{
		secret:          opts.Secret,
		previousSecrets: prev,
		expires:         exp,
	}
}

// CreateAccessToken signs a new HS256 access token and returns (token, jti, expiresAtMs, err).
func (m *Manager) CreateAccessToken(claims AccessClaims, ttl time.Duration) (string, string, int64, error) {
	if m == nil || m.secret == "" {
		return "", "", 0, errs.ErrInternalServer.WrapMsg("jwt signing secret is empty")
	}
	if ttl <= 0 {
		ttl = m.expires
		if ttl <= 0 {
			ttl = 2 * time.Hour
		}
	}
	if strings.TrimSpace(claims.UserID) == "" {
		return "", "", 0, errs.ErrArgs.WrapMsg("UserID claim is required")
	}

	now := time.Now().UTC()
	if claims.TokenType == "" && claims.SessionID != "" {
		if claims.IsGuest {
			claims.TokenType = "guest"
		} else {
			claims.TokenType = "access"
		}
	}
	jti := uuid.NewString()
	claims.RegisteredClaims = jwtv5.RegisteredClaims{
		ID:        jti,
		ExpiresAt: jwtv5.NewNumericDate(now.Add(ttl)),
		IssuedAt:  jwtv5.NewNumericDate(now),
		NotBefore: jwtv5.NewNumericDate(now.Add(-time.Minute)),
	}

	tok := jwtv5.NewWithClaims(jwtv5.SigningMethodHS256, claims)
	signed, err := tok.SignedString([]byte(m.secret))
	if err != nil {
		return "", "", 0, errs.WrapMsg(err, "sign access token")
	}
	return signed, jti, claims.ExpiresAt.Time.UnixMilli(), nil
}

// ParseAccessToken verifies an HS256 access token, rotating across PreviousSecrets only on signature mismatch.
func (m *Manager) ParseAccessToken(tokenStr string) (*AccessClaims, error) {
	if m == nil || m.secret == "" {
		return nil, errs.ErrTokenInvalid.WrapMsg("jwt verification secret is empty")
	}
	claims, err, sigMismatch := parseWithSecret(tokenStr, m.secret)
	if err == nil {
		return claims, nil
	}
	if sigMismatch && len(m.previousSecrets) > 0 {
		for _, prev := range m.previousSecrets {
			claims2, err2, sigMismatch2 := parseWithSecret(tokenStr, prev)
			if err2 == nil {
				return claims2, nil
			}
			if !sigMismatch2 {
				return nil, err2
			}
		}
	}
	return nil, err
}

func parseWithSecret(tokenStr, secret string) (*AccessClaims, error, bool) {
	claims := &AccessClaims{}
	parsed, err := jwtv5.ParseWithClaims(
		tokenStr,
		claims,
		func(tok *jwtv5.Token) (any, error) {
			if tok.Method == nil || tok.Method.Alg() != jwtv5.SigningMethodHS256.Alg() {
				return nil, jwtv5.ErrTokenUnverifiable
			}
			return []byte(secret), nil
		},
		jwtv5.WithValidMethods([]string{jwtv5.SigningMethodHS256.Alg()}),
	)
	if err != nil {
		switch {
		case errors.Is(err, jwtv5.ErrTokenMalformed):
			return nil, errs.ErrTokenMalformed.Wrap(), false
		case errors.Is(err, jwtv5.ErrTokenExpired):
			return nil, errs.ErrTokenExpired.Wrap(), false
		case errors.Is(err, jwtv5.ErrTokenNotValidYet):
			return nil, errs.ErrTokenNotValidYet.Wrap(), false
		case errors.Is(err, jwtv5.ErrTokenSignatureInvalid):
			return nil, errs.ErrTokenInvalid.Wrap(), true
		case errors.Is(err, jwtv5.ErrTokenUnverifiable):
			return nil, errs.ErrTokenInvalid.WrapMsg("unsupported token algorithm"), false
		default:
			return nil, errs.ErrTokenUnknown.WrapMsg(err.Error()), false
		}
	}
	if !parsed.Valid || strings.TrimSpace(claims.UserID) == "" {
		return nil, errs.ErrTokenInvalid.WrapMsg("missing UserID claim"), false
	}
	return claims, nil, false
}

// GenerateRefreshToken produces a 256-bit opaque token prefixed with "rt_" and its SHA-256 hex digest.
func GenerateRefreshToken() (raw string, hashHex string, err error) {
	var buf [32]byte
	if _, err = rand.Read(buf[:]); err != nil {
		return "", "", errs.WrapMsg(err, "generate refresh token entropy failed")
	}
	raw = "rt_" + base64.RawURLEncoding.EncodeToString(buf[:])
	return raw, HashRefreshToken(raw), nil
}

// HashRefreshToken computes the lowercase SHA-256 hex digest of a raw refresh token.
func HashRefreshToken(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:])
}

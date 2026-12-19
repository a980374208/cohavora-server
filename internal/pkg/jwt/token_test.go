// SPDX-License-Identifier: Apache-2.0

package jwt

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

func TestCreateAndParseAccessTokenAndRotation(t *testing.T) {
	oldSecret := strings.Repeat("o", 32)
	newSecret := strings.Repeat("n", 32)
	wrongSecret := strings.Repeat("w", 32)

	oldMgr := NewManager(Options{Secret: oldSecret, Expires: time.Hour})
	tok, jti, expMs, err := oldMgr.CreateAccessToken(AccessClaims{
		UserID:        "user-10000",
		SessionID:     "sess-1",
		DeviceID:      "dev-1",
		Platform:      "windows",
		PlatformGroup: "desktop",
		TokenVersion:  2,
		AuthEpoch:     3,
	}, 0)
	if err != nil {
		t.Fatalf("CreateAccessToken failed: %v", err)
	}
	if tok == "" || jti == "" || expMs <= time.Now().UnixMilli() {
		t.Fatalf("unexpected token metadata: jti=%q expMs=%d", jti, expMs)
	}

	// New manager with oldSecret in PreviousSecrets must verify rotated token.
	rotMgr := NewManager(Options{
		Secret:          newSecret,
		PreviousSecrets: []string{oldSecret},
	})
	claims, err := rotMgr.ParseAccessToken(tok)
	if err != nil {
		t.Fatalf("expected rotated secret to verify token, got %v", err)
	}
	if claims.UserID != "user-10000" || claims.SessionID != "sess-1" || claims.TokenType != "access" || claims.ID != jti {
		t.Fatalf("unexpected parsed claims: %+v", claims)
	}

	// Wrong secret without fallback must return ErrTokenInvalid.
	otherMgr := NewManager(Options{Secret: wrongSecret})
	if _, err := otherMgr.ParseAccessToken(tok); !errs.ErrTokenInvalid.Is(err) {
		t.Fatalf("expected ErrTokenInvalid for wrong secret, got %v", err)
	}
}

func TestParseAccessTokenRejectsExpiredNotBeforeMalformedAlgAndEmptyUser(t *testing.T) {
	secret := strings.Repeat("s", 32)
	mgr := NewManager(Options{Secret: secret, PreviousSecrets: []string{strings.Repeat("p", 32)}})

	// 1. Expired token (even if signed with previous secret -> returns ErrTokenExpired, not invalid).
	prevTok := jwtv5.NewWithClaims(jwtv5.SigningMethodHS256, AccessClaims{
		UserID: "u1",
		RegisteredClaims: jwtv5.RegisteredClaims{
			ExpiresAt: jwtv5.NewNumericDate(time.Now().Add(-5 * time.Minute)),
			IssuedAt:  jwtv5.NewNumericDate(time.Now().Add(-10 * time.Minute)),
		},
	})
	expiredStr, err := prevTok.SignedString([]byte(strings.Repeat("p", 32)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ParseAccessToken(expiredStr); !errs.ErrTokenExpired.Is(err) {
		t.Fatalf("expected ErrTokenExpired, got %v", err)
	}

	// 2. NotValidYet token.
	nbfTok := jwtv5.NewWithClaims(jwtv5.SigningMethodHS256, AccessClaims{
		UserID: "u1",
		RegisteredClaims: jwtv5.RegisteredClaims{
			NotBefore: jwtv5.NewNumericDate(time.Now().Add(10 * time.Minute)),
			ExpiresAt: jwtv5.NewNumericDate(time.Now().Add(20 * time.Minute)),
		},
	})
	nbfStr, err := nbfTok.SignedString([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ParseAccessToken(nbfStr); !errs.ErrTokenNotValidYet.Is(err) {
		t.Fatalf("expected ErrTokenNotValidYet, got %v", err)
	}

	// 3. Malformed token.
	if _, err := mgr.ParseAccessToken("not.a.jwt"); !errs.ErrTokenMalformed.Is(err) {
		t.Fatalf("expected ErrTokenMalformed, got %v", err)
	}

	// 4. alg:none rejection.
	noneHeader := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	nonePayload := base64.RawURLEncoding.EncodeToString([]byte(`{"UserID":"u1","exp":4102444800}`))
	noneToken := noneHeader + "." + nonePayload + "."
	if _, err := mgr.ParseAccessToken(noneToken); !errs.ErrTokenInvalid.Is(err) {
		t.Fatalf("expected ErrTokenInvalid for alg:none, got %v", err)
	}

	// 5. RS256 rejection.
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsTok := jwtv5.NewWithClaims(jwtv5.SigningMethodRS256, AccessClaims{
		UserID: "u1",
		RegisteredClaims: jwtv5.RegisteredClaims{
			ExpiresAt: jwtv5.NewNumericDate(time.Now().Add(time.Hour)),
		},
	})
	rsStr, err := rsTok.SignedString(rsaKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ParseAccessToken(rsStr); !errs.ErrTokenInvalid.Is(err) {
		t.Fatalf("expected ErrTokenInvalid for RS256, got %v", err)
	}

	// 6. Empty UserID rejection.
	emptyUserTok := jwtv5.NewWithClaims(jwtv5.SigningMethodHS256, AccessClaims{
		UserID: "   ",
		RegisteredClaims: jwtv5.RegisteredClaims{
			ExpiresAt: jwtv5.NewNumericDate(time.Now().Add(time.Hour)),
		},
	})
	emptyUserStr, err := emptyUserTok.SignedString([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ParseAccessToken(emptyUserStr); !errs.ErrTokenInvalid.Is(err) {
		t.Fatalf("expected ErrTokenInvalid for empty UserID, got %v", err)
	}
}

func TestGenerateAndHashRefreshToken(t *testing.T) {
	seen := make(map[string]struct{}, 100)
	for i := 0; i < 100; i++ {
		raw, hashHex, err := GenerateRefreshToken()
		if err != nil {
			t.Fatalf("GenerateRefreshToken failed: %v", err)
		}
		if !strings.HasPrefix(raw, "rt_") || len(hashHex) != 64 {
			t.Fatalf("unexpected refresh token format: raw=%q hash=%q", raw, hashHex)
		}
		if HashRefreshToken("  "+raw+" ") != hashHex {
			t.Fatal("HashRefreshToken mismatch")
		}
		if _, dup := seen[raw]; dup {
			t.Fatalf("duplicate refresh token generated: %q", raw)
		}
		seen[raw] = struct{}{}
	}
	if HashRefreshToken("   ") != "" {
		t.Fatal("expected empty hash for blank token")
	}
}

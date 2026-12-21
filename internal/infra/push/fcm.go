// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package push

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/a980374208/cohavora-server/internal/config"
)

const (
	defaultFCMTokenURI     = "https://oauth2.googleapis.com/token"
	defaultFCMEndpointBase = "https://fcm.googleapis.com"
	fcmMessagingScope      = "https://www.googleapis.com/auth/firebase.messaging"
	minFCMTTLSec           = 5
	maxFCMTTLSec           = 60
	defaultFCMTTLSec       = 45
)

type fcmServiceAccount struct {
	ProjectID   string `json:"project_id"`
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri"`
}

// FCMProvider delivers high-priority data-only wake payloads via FCM HTTP v1.
type FCMProvider struct {
	projectID    string
	clientEmail  string
	privateKey   *rsa.PrivateKey
	tokenURI     string
	endpointBase string
	httpClient   *http.Client

	mu          sync.Mutex
	tokenFlight singleflight.Group
	accessToken string
	expiresAt   time.Time
}

// NewFCMProvider parses service account credentials from cfg and creates an FCMProvider.
func NewFCMProvider(cfg config.FCMConfig, client *http.Client) (*FCMProvider, error) {
	saRaw := strings.TrimSpace(cfg.ServiceAccountJSON)
	if saRaw == "" && strings.TrimSpace(cfg.ServiceAccountFile) != "" {
		b, err := os.ReadFile(strings.TrimSpace(cfg.ServiceAccountFile))
		if err != nil {
			return nil, fmt.Errorf("read fcm service account file: %w", err)
		}
		saRaw = string(b)
	}
	if saRaw == "" {
		return nil, fmt.Errorf("fcm service account credentials are required")
	}

	var sa fcmServiceAccount
	if err := json.Unmarshal([]byte(saRaw), &sa); err != nil {
		return nil, fmt.Errorf("parse fcm service account json: %w", err)
	}
	projectID := strings.TrimSpace(cfg.ProjectID)
	if projectID == "" {
		projectID = strings.TrimSpace(sa.ProjectID)
	}
	if projectID == "" || strings.TrimSpace(sa.ClientEmail) == "" || strings.TrimSpace(sa.PrivateKey) == "" {
		return nil, fmt.Errorf("fcm service account missing project_id, client_email, or private_key")
	}

	rsaKey, err := parseRSAPrivateKey(sa.PrivateKey)
	if err != nil {
		return nil, fmt.Errorf("parse fcm private key: %w", err)
	}

	tokenURI := strings.TrimSpace(cfg.TokenURI)
	if tokenURI == "" {
		tokenURI = strings.TrimSpace(sa.TokenURI)
	}
	if tokenURI == "" {
		tokenURI = defaultFCMTokenURI
	}
	if err := validatePushEndpointURL(tokenURI); err != nil {
		return nil, fmt.Errorf("invalid fcm token uri: %w", err)
	}

	endpointBase := strings.TrimRight(strings.TrimSpace(cfg.EndpointBase), "/")
	if endpointBase == "" {
		endpointBase = defaultFCMEndpointBase
	}
	if err := validatePushEndpointURL(endpointBase); err != nil {
		return nil, fmt.Errorf("invalid fcm endpoint base: %w", err)
	}

	return &FCMProvider{
		projectID:    projectID,
		clientEmail:  strings.TrimSpace(sa.ClientEmail),
		privateKey:   rsaKey,
		tokenURI:     tokenURI,
		endpointBase: endpointBase,
		httpClient:   hardenPushHTTPClient(client),
	}, nil
}

func parseRSAPrivateKey(pemStr string) (*rsa.PrivateKey, error) {
	normalized := strings.ReplaceAll(pemStr, `\n`, "\n")
	block, _ := pem.Decode([]byte(normalized))
	if block == nil {
		return nil, fmt.Errorf("invalid PEM block")
	}
	if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := key.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("private key is not RSA")
		}
		return rsaKey, nil
	}
	if rsaKey, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return rsaKey, nil
	}
	return nil, fmt.Errorf("unsupported RSA private key format")
}

// Name returns ProviderFCM.
func (p *FCMProvider) Name() string {
	return ProviderFCM
}

func (p *FCMProvider) getAccessToken(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	p.mu.Lock()
	if p.accessToken != "" && time.Now().Add(60*time.Second).Before(p.expiresAt) {
		tok := p.accessToken
		p.mu.Unlock()
		return tok, nil
	}
	p.mu.Unlock()

	v, err, _ := p.tokenFlight.Do("oauth", func() (any, error) {
		p.mu.Lock()
		if p.accessToken != "" && time.Now().Add(60*time.Second).Before(p.expiresAt) {
			tok := p.accessToken
			p.mu.Unlock()
			return tok, nil
		}
		p.mu.Unlock()

		reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		now := time.Now()
		headerJSON, _ := json.Marshal(map[string]string{
			"alg": "RS256",
			"typ": "JWT",
		})
		claimsJSON, _ := json.Marshal(map[string]any{
			"iss":   p.clientEmail,
			"sub":   p.clientEmail,
			"scope": fcmMessagingScope,
			"aud":   p.tokenURI,
			"iat":   now.Unix(),
			"exp":   now.Add(time.Hour).Unix(),
		})

		unsigned := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
		digest := sha256.Sum256([]byte(unsigned))
		sig, err := rsa.SignPKCS1v15(rand.Reader, p.privateKey, crypto.SHA256, digest[:])
		if err != nil {
			return "", fmt.Errorf("sign fcm oauth assertion: %w", err)
		}
		assertion := unsigned + "." + base64.RawURLEncoding.EncodeToString(sig)

		form := url.Values{}
		form.Set("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
		form.Set("assertion", assertion)

		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, p.tokenURI, strings.NewReader(form.Encode()))
		if err != nil {
			return "", fmt.Errorf("create oauth token request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		resp, err := p.httpClient.Do(req)
		if err != nil {
			return "", fmt.Errorf("exchange fcm oauth token: %w", err)
		}
		defer resp.Body.Close()

		body, err := io.ReadAll(io.LimitReader(resp.Body, maxProviderResponseBytes))
		if err != nil {
			return "", fmt.Errorf("read fcm oauth token response: %w", err)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return "", fmt.Errorf("fcm oauth token endpoint returned status=%d", resp.StatusCode)
		}

		var tokenResp struct {
			AccessToken string `json:"access_token"`
			ExpiresIn   int64  `json:"expires_in"`
		}
		if err := json.Unmarshal(body, &tokenResp); err != nil || tokenResp.AccessToken == "" {
			return "", fmt.Errorf("invalid fcm oauth token response")
		}

		expiresIn := tokenResp.ExpiresIn
		if expiresIn <= 0 {
			expiresIn = 3600
		}

		p.mu.Lock()
		p.accessToken = tokenResp.AccessToken
		p.expiresAt = time.Now().Add(time.Duration(expiresIn) * time.Second)
		p.mu.Unlock()
		return tokenResp.AccessToken, nil
	})
	if err != nil {
		return "", err
	}
	tok, _ := v.(string)
	return tok, nil
}

type fcmErrorEnvelope struct {
	Error struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
		Details []struct {
			Type      string `json:"@type"`
			ErrorCode string `json:"errorCode"`
		} `json:"details"`
	} `json:"error"`
}

// Send posts a high-priority data-only FCM v1 message and classifies invalid-token responses.
func (p *FCMProvider) Send(ctx context.Context, target *DeviceToken, msg WakePayload) SendResult {
	if target == nil || strings.TrimSpace(target.Token) == "" {
		return SendResult{TokenInvalid: true, Err: fmt.Errorf("fcm empty target token")}
	}

	ttlSec := defaultFCMTTLSec
	if msg.TTLSeconds > 0 {
		ttlSec = msg.TTLSeconds
		if ttlSec < minFCMTTLSec {
			ttlSec = minFCMTTLSec
		} else if ttlSec > maxFCMTTLSec {
			ttlSec = maxFCMTTLSec
		}
	}

	data := map[string]string{
		"type":   msg.Type,
		"callID": msg.CallID,
	}
	if msg.ExpiresAtMs > 0 {
		data["expiresAtMs"] = strconv.FormatInt(msg.ExpiresAtMs, 10)
	}

	reqPayload, err := json.Marshal(map[string]any{
		"message": map[string]any{
			"token": strings.TrimSpace(target.Token),
			"android": map[string]any{
				"priority": "HIGH",
				"ttl":      fmt.Sprintf("%ds", ttlSec),
			},
			"data": data,
		},
	})
	if err != nil {
		return SendResult{Err: fmt.Errorf("marshal fcm body: %w", err)}
	}

	endpoint := fmt.Sprintf("%s/v1/projects/%s/messages:send", p.endpointBase, url.PathEscape(p.projectID))
	var (
		statusCode int
		bodyBytes  []byte
	)
	for attempt := 0; attempt < 2; attempt++ {
		accessToken, err := p.getAccessToken(ctx)
		if err != nil {
			return SendResult{Err: err}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqPayload))
		if err != nil {
			return SendResult{Err: fmt.Errorf("create fcm send request: %w", err)}
		}
		req.Header.Set("Authorization", "Bearer "+accessToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err := p.httpClient.Do(req)
		if err != nil {
			return SendResult{Err: fmt.Errorf("send fcm request: %w", err)}
		}
		statusCode = resp.StatusCode
		bodyBytes, err = io.ReadAll(io.LimitReader(resp.Body, maxProviderResponseBytes))
		_ = resp.Body.Close()
		if err != nil {
			return SendResult{Err: fmt.Errorf("read fcm response: %w", err)}
		}

		if statusCode >= 200 && statusCode < 300 {
			return SendResult{Delivered: true, ProviderCode: strconv.Itoa(statusCode)}
		}
		if statusCode == http.StatusUnauthorized {
			p.mu.Lock()
			if p.accessToken == accessToken {
				p.accessToken = ""
				p.expiresAt = time.Time{}
			}
			p.mu.Unlock()
			if attempt == 0 {
				continue
			}
		}
		break
	}

	var errEnv fcmErrorEnvelope
	if len(bodyBytes) > 0 {
		_ = json.Unmarshal(bodyBytes, &errEnv)
	}
	providerCode := errEnv.Error.Status
	tokenInvalid := statusCode == http.StatusNotFound ||
		strings.EqualFold(errEnv.Error.Status, "UNREGISTERED")
	for _, d := range errEnv.Error.Details {
		if strings.EqualFold(d.ErrorCode, "UNREGISTERED") ||
			strings.EqualFold(d.ErrorCode, "REGISTRATION_TOKEN_NOT_REGISTERED") {
			tokenInvalid = true
			providerCode = d.ErrorCode
		}
	}
	if !tokenInvalid && strings.EqualFold(errEnv.Error.Status, "INVALID_ARGUMENT") &&
		strings.Contains(strings.ToLower(errEnv.Error.Message), "registration token") {
		tokenInvalid = true
	}
	if providerCode == "" {
		providerCode = strconv.Itoa(statusCode)
	}

	return SendResult{
		Delivered:    false,
		TokenInvalid: tokenInvalid,
		ProviderCode: providerCode,
		Err:          fmt.Errorf("fcm rejected status=%d code=%s", statusCode, providerCode),
	}
}

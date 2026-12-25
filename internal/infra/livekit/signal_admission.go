// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package livekit

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
)

const (
	admissionAttribute = "cohavora.admission"
	blockedAdmission   = "blocked:"
	admissionTTL       = 30 * 24 * time.Hour
)

var releaseAdmission = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) end
return 0
`)

type signalAdmission struct {
	versions map[string]bool
	redis    goredis.UniversalClient
	proxy    *httputil.ReverseProxy
}

// NewProtected constructs a LiveKit Client with signaling admission enforcement and
// reverse-proxy handling enabled for /rtc, /rtc/v1, /rtc/validate, and /rtc/v1/validate.
func NewProtected(cfg config.LiveKitConfig, rdb goredis.UniversalClient, log *zap.Logger) (*Client, error) {
	versions := cfg.SignalVersions
	if versions == nil {
		versions = []string{"v0", "v1"}
	}
	if len(versions) == 0 {
		return nil, errors.New("no signaling versions enabled")
	}
	enabled := make(map[string]bool)
	for _, v := range versions {
		if (v != "v0" && v != "v1") || enabled[v] {
			return nil, errors.New("unknown or duplicate signaling version")
		}
		enabled[v] = true
	}
	upstream, err := url.Parse(cfg.InnerURL)
	if err != nil || upstream.Host == "" || upstream.User != nil || upstream.RawQuery != "" || upstream.Fragment != "" ||
		(upstream.Path != "" && upstream.Path != "/") || cfg.APIKey == "" || cfg.APISecret == "" || rdb == nil {
		return nil, errors.New("invalid LiveKit admission configuration")
	}
	switch upstream.Scheme {
	case "ws":
		upstream.Scheme = "http"
	case "wss":
		upstream.Scheme = "https"
	case "http", "https":
	default:
		return nil, errors.New("invalid LiveKit upstream scheme")
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = (&net.Dialer{Timeout: 2 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = 3 * time.Second
	transport.ResponseHeaderTimeout = 5 * time.Second
	proxy.Transport = transport
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		http.Error(w, "signaling unavailable", http.StatusBadGateway)
	}
	c := NewClient(cfg, log)
	c.admission = &signalAdmission{redis: rdb, proxy: proxy, versions: enabled}
	return c, nil
}

func admissionKey(room, identity string) string {
	return fmt.Sprintf("om:lk:admission:%x", sha256.Sum256([]byte(fmt.Sprintf("%d:%s%s", len(room), room, identity))))
}

func (a *signalAdmission) lock(ctx context.Context, key string) (func(), error) {
	key += ":lock"
	owner := uuid.NewString()
	for tries := 0; tries < 30; tries++ {
		ok, err := a.redis.SetNX(ctx, key, owner, 20*time.Second).Result()
		if err != nil {
			return nil, err
		}
		if ok {
			return func() {
				releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = releaseAdmission.Run(releaseCtx, a.redis, []string{key}, owner).Err()
			}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(30 * time.Millisecond):
		}
	}
	return nil, errors.New("room admission is busy")
}

func (c *Client) admissionGeneration(ctx context.Context, room, identity string, invitedVersion *string, snapshot bool) (string, error) {
	if c == nil || c.admission == nil {
		return "", nil
	}
	key := admissionKey(room, identity)
	unlock, err := c.admission.lock(ctx, key)
	if err != nil {
		return "", err
	}
	defer unlock()
	value, err := c.admission.redis.Get(ctx, key).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return "", err
	}
	if invitedVersion != nil && value != *invitedVersion {
		return "", errs.ErrMeetingAuthCheck.WrapMsg("invitation no longer current")
	}
	blocked := strings.HasPrefix(value, blockedAdmission)
	if snapshot && blocked {
		return value, nil
	}
	if blocked && invitedVersion == nil {
		return "", errs.ErrMeetingAuthCheck.WrapMsg("participant requires a new invitation")
	}
	if value == "" || blocked {
		value = uuid.NewString()
	}
	if err := c.admission.redis.Set(ctx, key, value, admissionTTL).Err(); err != nil {
		return "", err
	}
	return value, nil
}

// KickParticipant revokes identity's current admission generation and removes the
// participant from roomID on LiveKit.
func (c *Client) KickParticipant(ctx context.Context, roomID, identity string) error {
	if c == nil || c.admission == nil {
		return c.RemoveParticipant(ctx, roomID, identity)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	key := admissionKey(roomID, identity)
	unlock, err := c.admission.lock(ctx, key)
	if err != nil {
		return err
	}
	defer unlock()
	if err := c.admission.redis.Set(ctx, key, blockedAdmission+uuid.NewString(), admissionTTL).Err(); err != nil {
		return err
	}
	return c.RemoveParticipant(ctx, roomID, identity)
}

// EvictParticipantSession revokes identity's active signaling admission generation (if not already
// host-blocked) and removes the participant from LiveKit if currently connected, without setting a
// host-kick block so the user may later rejoin via a fresh authenticated JoinMeeting.
func (c *Client) EvictParticipantSession(ctx context.Context, roomID, identity string) error {
	if c != nil && c.admission != nil {
		lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		key := admissionKey(roomID, identity)
		unlock, err := c.admission.lock(lockCtx, key)
		if err != nil {
			return err
		}
		val, getErr := c.admission.redis.Get(lockCtx, key).Result()
		if getErr != nil && !errors.Is(getErr, goredis.Nil) {
			unlock()
			return getErr
		}
		if val != "" && !strings.HasPrefix(val, blockedAdmission) {
			if delErr := c.admission.redis.Del(lockCtx, key).Err(); delErr != nil {
				unlock()
				return delErr
			}
		}
		unlock()
	}
	err := c.RemoveParticipant(ctx, roomID, identity)
	if err != nil && (errors.Is(err, errs.ErrRecordNotFound) || errs.IsCode(err, errs.RecordNotFoundError)) {
		return nil
	}
	return err
}

// ClearParticipantBlock removes a host-kick admission block for (roomID, identity) when
// an authorized organizer explicitly re-invites the participant.
func (c *Client) ClearParticipantBlock(ctx context.Context, roomID, identity string) error {
	if c == nil || c.admission == nil {
		return nil
	}
	lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	key := admissionKey(roomID, identity)
	unlock, err := c.admission.lock(lockCtx, key)
	if err != nil {
		return err
	}
	defer unlock()
	val, getErr := c.admission.redis.Get(lockCtx, key).Result()
	if getErr != nil {
		if errors.Is(getErr, goredis.Nil) {
			return nil
		}
		return getErr
	}
	if strings.HasPrefix(val, blockedAdmission) {
		return c.admission.redis.Del(lockCtx, key).Err()
	}
	return nil
}

// GetInvitedJoinToken issues a join token only if admissionVer matches the current
// admission snapshot for (roomID, identity), unblocking a kicked participant on re-invite.
func (c *Client) GetInvitedJoinToken(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, admissionVer string) (string, string, error) {
	return c.GetInvitedJoinTokenWithGrant(ctx, roomID, identity, metadata, admissionVer, MediaPublishGrant{
		Restricted:     false,
		CanPublish:     true,
		CanPublishData: true,
	})
}

// GetInvitedJoinTokenWithGrant issues an invitation-bound join token with explicit SFU media publish permissions.
func (c *Client) GetInvitedJoinTokenWithGrant(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, admissionVer string, grant MediaPublishGrant) (string, string, error) {
	return c.getJoinToken(ctx, roomID, identity, metadata, grant, &admissionVer)
}

// IsBlockedAdmissionVersion reports whether an admission snapshot represents a host-kicked block.
func IsBlockedAdmissionVersion(version string) bool {
	return strings.HasPrefix(strings.TrimSpace(version), blockedAdmission)
}

// InvitationAdmissionVersion snapshots the current admission state for (roomID, identity)
// without clearing any blocked state.
func (c *Client) InvitationAdmissionVersion(ctx context.Context, roomID, identity string) (string, error) {
	return c.InvitationAdmissionVersionForRole(ctx, roomID, identity, true)
}

// InvitationAdmissionVersionForRole snapshots the admission state for (roomID, identity).
// When allowUnblock is false, a host-kicked participant ("blocked:*") is rejected rather than
// snapshotting the blocked token so non-host attendees cannot bypass a kick block via invite.
func (c *Client) InvitationAdmissionVersionForRole(ctx context.Context, roomID, identity string, allowUnblock bool) (string, error) {
	if c == nil || c.admission == nil {
		return "", nil
	}
	if !allowUnblock {
		key := admissionKey(roomID, identity)
		unlock, err := c.admission.lock(ctx, key)
		if err != nil {
			return "", err
		}
		val, getErr := c.admission.redis.Get(ctx, key).Result()
		if getErr != nil && !errors.Is(getErr, goredis.Nil) {
			unlock()
			return "", getErr
		}
		if strings.HasPrefix(val, blockedAdmission) {
			unlock()
			return "", errs.ErrCallPermissionDenied.WrapMsg("only host or co-host can re-invite a removed participant")
		}
		if val == "" {
			val = uuid.NewString()
			if setErr := c.admission.redis.Set(ctx, key, val, admissionTTL).Err(); setErr != nil {
				unlock()
				return "", setErr
			}
		}
		unlock()
		return val, nil
	}
	return c.admissionGeneration(ctx, roomID, identity, nil, true)
}

type signalClaims struct {
	jwt.RegisteredClaims
	Video      *auth.VideoGrant  `json:"video"`
	Name       string            `json:"name,omitempty"`
	Metadata   string            `json:"metadata,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// ServeHTTP enforces LiveKit signaling admission tickets before proxying signaling
// requests to the internal LiveKit server.
func (c *Client) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if c == nil || c.admission == nil {
		http.Error(w, "signaling proxy not configured", http.StatusServiceUnavailable)
		return
	}
	validate := r.URL.Path == "/rtc/validate" || r.URL.Path == "/rtc/v1/validate"
	v1 := r.URL.Path == "/rtc/v1" || r.URL.Path == "/rtc/v1/validate"
	version := "v0"
	if v1 {
		version = "v1"
	} else if r.URL.Path != "/rtc" && !validate {
		http.Error(w, "unsupported signaling version", http.StatusNotFound)
		return
	}
	if !c.admission.versions[version] {
		http.Error(w, "signaling version disabled", http.StatusNotFound)
		return
	}
	if validate && r.Method == http.MethodOptions {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", http.MethodGet)
		w.Header().Set("Access-Control-Allow-Headers", "Authorization")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Query().Has("publish") {
		http.Error(w, "unsupported signaling parameter", http.StatusBadRequest)
		return
	}
	raw := r.URL.Query().Get("access_token")
	if header := r.Header.Get("Authorization"); header != "" {
		var ok bool
		raw, ok = strings.CutPrefix(header, "Bearer ")
		if !ok {
			http.Error(w, "invalid signaling ticket", http.StatusUnauthorized)
			return
		}
	}
	var claims signalClaims
	parsed, err := jwt.ParseWithClaims(
		raw,
		&claims,
		func(tok *jwt.Token) (any, error) {
			if tok.Method == nil || tok.Method.Alg() != jwt.SigningMethodHS256.Alg() {
				return nil, jwt.ErrTokenUnverifiable
			}
			return []byte(c.cfg.APISecret), nil
		},
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
	)
	if err != nil || !parsed.Valid || claims.Issuer != c.cfg.APIKey || claims.ExpiresAt == nil || claims.Subject == "" ||
		claims.Video == nil || !claims.Video.RoomJoin || claims.Video.Room == "" || claims.Attributes[admissionAttribute] == "" {
		http.Error(w, "invalid signaling ticket", http.StatusUnauthorized)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 7*time.Second)
	defer cancel()
	key := admissionKey(claims.Video.Room, claims.Subject)
	unlock, err := c.admission.lock(ctx, key)
	if err != nil {
		logger.FromContext(ctx, c.logger).Warn("acquire livekit admission lock failed", zap.Error(err))
		http.Error(w, "signaling unavailable", http.StatusServiceUnavailable)
		return
	}

	// Keep the kick serialized through the upstream response, not through the life of the WebSocket.
	locked := true
	release := func() {
		if locked {
			locked = false
			unlock()
		}
	}
	defer release()
	generation, err := c.admission.redis.Get(ctx, key).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		logger.FromContext(ctx, c.logger).Warn("read livekit admission state failed", zap.Error(err))
		http.Error(w, "signaling unavailable", http.StatusServiceUnavailable)
		return
	}
	if generation == "" || strings.HasPrefix(generation, blockedAdmission) || generation != claims.Attributes[admissionAttribute] {
		http.Error(w, "signaling ticket revoked", http.StatusForbidden)
		return
	}
	// Check revocation first: a rejected ticket must never trigger a v0 retry.
	// LiveKit v1 can merge attributes from a wrapped join request. For
	// participants allowed to edit attributes, keep signaling on v0 and omit
	// client-supplied attributes so the signed generation governs admission.
	if claims.Video.GetCanUpdateOwnMetadata() && (v1 || r.URL.Query().Has("join_request")) {
		if v1 && c.admission.versions["v0"] {
			http.NotFound(w, r)
		} else {
			http.Error(w, "unsupported join attributes", http.StatusForbidden)
		}
		return
	}

	upstream := &httputil.ReverseProxy{
		Rewrite:        c.admission.proxy.Rewrite,
		Director:       c.admission.proxy.Director,
		Transport:      c.admission.proxy.Transport,
		ErrorHandler:   c.admission.proxy.ErrorHandler,
		ModifyResponse: func(_ *http.Response) error { release(); return nil },
	}
	request := r.Clone(r.Context())
	query := request.URL.Query()
	query.Del("access_token")
	query.Del("attributes")
	request.URL.RawQuery = query.Encode()
	request.Header.Set("Authorization", "Bearer "+raw)
	upstream.ServeHTTP(w, request)
}

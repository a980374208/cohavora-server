// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package ws implements the WebSocket real-time event and presence gateway.
package ws

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	maxViewportWatch   = 200
	maxFixedWatch      = 500
	maxGuildWatch      = 200
	presenceBatchTick  = 200 * time.Millisecond
	writeWait          = 10 * time.Second
	pongWait           = 55 * time.Second
	closeCodeKicked        = 4001
	maxInboundMsgBytes     = 64 * 1024
	maxAckCallIDLen        = 128
	guildPresSemCapacity   = 16
	userGuildsCacheTTL     = 15 * time.Second
	userGuildsCacheMaxSize = 10000
)

const (
	ctxUserIDKey        = "opUserID"
	ctxSessionIDKey     = "cohavora_session_id"
	ctxDeviceIDKey      = "cohavora_device_id"
	ctxPlatformKey      = "cohavora_platform"
	ctxPlatformGroupKey = "cohavora_platform_group"
	ctxOperationIDKey   = "operationID"
)

// SessionValidator validates live session state and enumerates active user sessions.
type SessionValidator interface {
	ValidateAccessToken(ctx context.Context, req *dto.ValidateAccessTokenReq) (*dto.ValidateAccessTokenResp, error)
	ListUserSessions(ctx context.Context, req *dto.ListUserSessionsReq) (*dto.ListUserSessionsResp, error)
}

type sessionLivenessValidator interface {
	ValidateSessionLiveness(ctx context.Context, userID, sessionID string) error
}

// ActiveCallFinder resolves a user's currently ringing incoming call during WS hello handshake.
type ActiveCallFinder interface {
	GetActiveIncomingCall(ctx context.Context, req *dto.GetActiveIncomingCallReq) (*dto.GetActiveIncomingCallResp, error)
}

// PresenceAuthorizer filters presence.watch targets to contacts and org-visible colleagues.
type PresenceAuthorizer interface {
	FilterWatchablePresenceTargets(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]struct{}, error)
}

// GuildMembershipFinder resolves joined guilds on connect and authorizes `guild.watch`
// and co-member `presence.watch` subscriptions.
type GuildMembershipFinder interface {
	ListJoinedGuildIDs(ctx context.Context, userID string) ([]string, error)
	FilterMemberGuildIDs(ctx context.Context, userID string, guildIDs []string) (map[string]struct{}, error)
	FilterCoMemberUserIDs(ctx context.Context, viewerUserID string, candidateUserIDs []string) (map[string]struct{}, error)
}

type pendingAcceptedCallRecoverer interface {
	PeekPendingAcceptedCall(ctx context.Context, userID, sessionID string) (json.RawMessage, error)
	AckPendingAcceptedCall(ctx context.Context, userID, sessionID, callID string) error
}

// Options configures a WebSocket Gateway instance.
type Options struct {
	Redis              goredis.UniversalClient
	EventHub           *events.Hub
	CallFinder         ActiveCallFinder
	PresenceAuthorizer PresenceAuthorizer
	GuildMemberships   GuildMembershipFinder
	Sessions           SessionValidator
	TokenConfig        config.TokenConfig
	Metrics            *metrics.Registry
	Logger             *zap.Logger
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type clientFrame struct {
	Type         string   `json:"type"`
	CallID       string   `json:"callID,omitempty"`
	ManualStatus string   `json:"manualStatus,omitempty"`
	FixedUserIDs []string `json:"fixedUserIDs,omitempty"`
	UserIDs      []string `json:"userIDs,omitempty"`
	GuildIDs     []string `json:"guildIDs,omitempty"`
	GuildIDsAlt  []string `json:"guildIds,omitempty"`
}

type clientConn struct {
	id            string
	userID        string
	token         string
	sessionID     string
	deviceID      string
	platform      string
	platformGroup string
	pingCount     int
	ws            *websocket.Conn
	sendCh        chan []byte
	closeCh       chan struct{}
	closeOne      sync.Once
	log           *zap.Logger

	watchMu       sync.RWMutex
	fixedWatch    map[string]struct{}
	viewportWatch map[string]struct{}

	// indexedWatches mirrors the targets registered for this conn in Gateway.watchers.
	// Guarded exclusively by Gateway.mu (never acquire watchMu under Gateway.mu).
	indexedWatches map[string]struct{}
	// indexedGuilds mirrors the guild IDs registered for this conn in Gateway.guildWatchers.
	// Guarded exclusively by Gateway.mu.
	indexedGuilds map[string]struct{}

	presMu      sync.Mutex
	pendingPres map[string]events.PresenceRecord
	manualState string

	handshakeMu    sync.Mutex
	handshaking    bool
	preHelloFrames [][]byte
}

func (c *clientConn) closeSignal() {
	c.closeOne.Do(func() { close(c.closeCh) })
}

func (c *clientConn) hasRemoteWatches() bool {
	c.watchMu.RLock()
	defer c.watchMu.RUnlock()
	for id := range c.fixedWatch {
		if id != "" && id != c.userID {
			return true
		}
	}
	for id := range c.viewportWatch {
		if id != "" && id != c.userID {
			return true
		}
	}
	return false
}

func (c *clientConn) isWatching(targetUserID string) bool {
	if targetUserID == c.userID {
		return true
	}
	c.watchMu.RLock()
	defer c.watchMu.RUnlock()
	if _, ok := c.fixedWatch[targetUserID]; ok {
		return true
	}
	_, ok := c.viewportWatch[targetUserID]
	return ok
}

func (c *clientConn) queuePresence(rec events.PresenceRecord) {
	if rec.UserID != c.userID {
		rec.MeetingID = ""
	}
	c.presMu.Lock()
	if c.pendingPres == nil {
		c.pendingPres = make(map[string]events.PresenceRecord)
	}
	c.pendingPres[rec.UserID] = rec
	c.presMu.Unlock()
}

func (c *clientConn) drainPresence() []events.PresenceRecord {
	c.presMu.Lock()
	defer c.presMu.Unlock()
	if len(c.pendingPres) == 0 {
		return nil
	}
	out := make([]events.PresenceRecord, 0, len(c.pendingPres))
	for _, r := range c.pendingPres {
		out = append(out, r)
	}
	c.pendingPres = make(map[string]events.PresenceRecord)
	return out
}

func (c *clientConn) enqueueDirect(raw []byte) bool {
	select {
	case c.sendCh <- raw:
		return true
	default:
		// Slow consumer: close cleanly instead of dropping events so client reconnects via since_seq.
		if c.log != nil {
			c.log.Warn("ws slow consumer send buffer full; closing connection",
				zap.String("userID", c.userID),
				zap.String("connID", c.id),
			)
		}
		c.closeSignal()
		return false
	}
}

func (c *clientConn) enqueue(raw []byte) {
	c.handshakeMu.Lock()
	defer c.handshakeMu.Unlock()
	if c.handshaking {
		if len(c.preHelloFrames) >= cap(c.sendCh) {
			if c.log != nil {
				c.log.Warn("ws pre-hello buffer full; closing connection",
					zap.String("userID", c.userID),
					zap.String("connID", c.id),
				)
			}
			c.closeSignal()
			return
		}
		cp := append([]byte(nil), raw...)
		c.preHelloFrames = append(c.preHelloFrames, cp)
		return
	}
	c.enqueueDirect(raw)
}

func (c *clientConn) completeHandshake(helloEnv []byte, latestSeq int64) bool {
	c.handshakeMu.Lock()
	defer c.handshakeMu.Unlock()
	select {
	case <-c.closeCh:
		c.preHelloFrames = nil
		c.handshaking = false
		return false
	default:
	}
	buffered := c.preHelloFrames
	c.preHelloFrames = nil
	c.handshaking = false

	if !c.enqueueDirect(helloEnv) {
		return false
	}
	for _, raw := range buffered {
		var env events.Envelope
		if json.Unmarshal(raw, &env) == nil && env.Seq > 0 && env.Seq <= latestSeq {
			continue
		}
		if !c.enqueueDirect(raw) {
			return false
		}
	}
	return true
}

type cachedUserGuilds struct {
	guildIDs  []string
	expiresAt time.Time
}

// Gateway manages WebSocket event connections, sharded Redis Pub/Sub fan-out, and presence watches.
type Gateway struct {
	gatewayID        string
	rdb              goredis.UniversalClient
	eventHub         *events.Hub
	calls            ActiveCallFinder
	presenceAuth     PresenceAuthorizer
	guildMemberships GuildMembershipFinder
	sessions         SessionValidator
	tokCfg           config.TokenConfig
	metrics          *metrics.Registry
	log              *zap.Logger
	ctx              context.Context
	cancel           context.CancelFunc

	subReady     chan struct{}
	subReadyOnce sync.Once

	mu             sync.RWMutex
	closed         bool
	conns          map[string]map[string]*clientConn // userID -> connID -> conn
	watchers       map[string]map[*clientConn]struct{}
	guildWatchers  map[string]map[*clientConn]struct{}
	userGuildEpoch map[string]uint64

	guildPresSem    chan struct{}
	userGuildsMu    sync.RWMutex
	userGuildsCache map[string]cachedUserGuilds

	orgPruneMu      sync.Mutex
	orgPruneRunning bool
	orgPrunePending bool
}

// NewGateway initializes a Gateway from opts and starts sharded Redis Pub/Sub listeners when Redis is configured.
func NewGateway(opts Options) *Gateway {
	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	hub := opts.EventHub
	if hub == nil && opts.Redis != nil {
		hub = events.NewHub(opts.Redis)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var subReady chan struct{}
	if opts.Redis != nil {
		subReady = make(chan struct{})
	}
	gw := &Gateway{
		gatewayID:        "gw_" + uuid.New().String()[:8],
		rdb:              opts.Redis,
		eventHub:         hub,
		calls:            opts.CallFinder,
		presenceAuth:     opts.PresenceAuthorizer,
		guildMemberships: opts.GuildMemberships,
		sessions:         opts.Sessions,
		tokCfg:           opts.TokenConfig,
		metrics:          opts.Metrics,
		log:              log,
		ctx:              ctx,
		cancel:           cancel,
		subReady:         subReady,
		conns:            make(map[string]map[string]*clientConn),
		watchers:         make(map[string]map[*clientConn]struct{}),
		guildWatchers:    make(map[string]map[*clientConn]struct{}),
		userGuildEpoch:   make(map[string]uint64),
		guildPresSem:     make(chan struct{}, guildPresSemCapacity),
		userGuildsCache:  make(map[string]cachedUserGuilds),
	}
	if opts.Redis != nil {
		safe.Go(ctx, log, "ws-global-pubsub", gw.onPanic, func(context.Context) {
			gw.runGlobalPubSub()
		})
	}
	return gw
}

func (g *Gateway) onPanic(name string) {
	if g != nil && g.metrics != nil {
		g.metrics.IncBackgroundPanic(name)
	}
}

func (g *Gateway) markSubReady() {
	g.subReadyOnce.Do(func() {
		if g.subReady != nil {
			close(g.subReady)
		}
	})
}

func (g *Gateway) baseCtx() context.Context {
	if g != nil && g.ctx != nil {
		return g.ctx
	}
	return context.Background()
}

func (g *Gateway) updateConnMetricLocked() {
	if g.metrics == nil {
		return
	}
	total := 0
	for _, userConns := range g.conns {
		total += len(userConns)
	}
	g.metrics.SetWSConnections(float64(total))
}

// ActiveConnCount returns the number of currently tracked WebSocket connections.
func (g *Gateway) ActiveConnCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	total := 0
	for _, userConns := range g.conns {
		total += len(userConns)
	}
	return total
}

func (g *Gateway) isClosed() bool {
	if g == nil {
		return true
	}
	g.mu.RLock()
	closed := g.closed
	g.mu.RUnlock()
	return closed
}

// Close stops background Pub/Sub workers and closes all active WebSocket connections.
func (g *Gateway) Close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	var active []*clientConn
	for _, userConns := range g.conns {
		for _, conn := range userConns {
			active = append(active, conn)
			conn.indexedWatches = nil
			conn.indexedGuilds = nil
		}
	}
	g.conns = make(map[string]map[string]*clientConn)
	g.watchers = make(map[string]map[*clientConn]struct{})
	g.guildWatchers = make(map[string]map[*clientConn]struct{})
	g.updateConnMetricLocked()
	g.mu.Unlock()

	if g.cancel != nil {
		g.cancel()
	}
	g.markSubReady()
	for _, conn := range active {
		conn.closeSignal()
		if conn.ws != nil {
			_ = conn.ws.Close()
		}
	}
}

func (g *Gateway) handlePubSubMessage(msg *goredis.Message) {
	if msg == nil {
		return
	}
	switch {
	case msg.Channel == events.PresencePubSubChannel():
		var rec events.PresenceRecord
		if err := json.Unmarshal([]byte(msg.Payload), &rec); err != nil {
			return
		}
		g.fanoutPresence(rec)
	case msg.Channel == events.OrgBroadcastPubSubChannel():
		g.broadcastRaw([]byte(msg.Payload))
	case strings.HasPrefix(msg.Channel, events.UserShardChannelPrefix):
		if evt, ok := events.ParseShardedUserEventFull([]byte(msg.Payload)); ok {
			g.deliverToUserRouted(evt.UserID, []byte(evt.Envelope), evt.TargetSessionIDs, evt.ExcludeSessionIDs)
		}
	case strings.HasPrefix(msg.Channel, events.GuildShardChannelPrefix):
		if evt, ok := events.ParseShardedGuildEventFull([]byte(msg.Payload)); ok {
			g.fanoutGuildEvent(evt.GuildID, []byte(evt.Envelope), evt.HasAllowedUserFilter, evt.AllowedUserIDs)
		}
	}
}

func (g *Gateway) runGlobalPubSub() {
	defer g.markSubReady()
	ctx := g.baseCtx()
	channels := make([]string, 0, 2+events.UserPubSubShards+events.GuildPubSubShards)
	channels = append(channels, events.PresencePubSubChannel(), events.OrgBroadcastPubSubChannel())
	channels = append(channels, events.UserShardPubSubChannels()...)
	channels = append(channels, events.GuildShardPubSubChannels()...)

	backoff := 200 * time.Millisecond
	for ctx.Err() == nil {
		sub := g.rdb.Subscribe(ctx, channels...)
		deadline := time.Now().Add(2 * time.Second)
		confirmed := 0
		for confirmed < len(channels) {
			rem := time.Until(deadline)
			if rem <= 0 {
				break
			}
			msg, err := sub.ReceiveTimeout(ctx, rem)
			if err != nil {
				break
			}
			switch m := msg.(type) {
			case *goredis.Subscription:
				confirmed = m.Count
			case *goredis.Message:
				g.handlePubSubMessage(m)
			}
		}
		g.markSubReady()

		ch := sub.Channel()
		for {
			select {
			case <-ctx.Done():
				_ = sub.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					goto reconnect
				}
				backoff = 200 * time.Millisecond
				g.handlePubSubMessage(msg)
			}
		}
	reconnect:
		_ = sub.Close()
		if ctx.Err() != nil {
			return
		}
		logger.FromContext(ctx, g.log).Warn("ws global redis pubsub disconnected; reconnecting",
			zap.String("backoff", backoff.String()),
		)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff *= 2
		if backoff > 5*time.Second {
			backoff = 5 * time.Second
		}
	}
}

func (g *Gateway) getCachedUserGuilds(userID string) ([]string, bool) {
	userID = strings.TrimSpace(userID)
	if g == nil || userID == "" {
		return nil, false
	}
	g.userGuildsMu.RLock()
	entry, ok := g.userGuildsCache[userID]
	g.userGuildsMu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return entry.guildIDs, true
}

func (g *Gateway) setCachedUserGuilds(userID string, guildIDs []string) {
	userID = strings.TrimSpace(userID)
	if g == nil || userID == "" {
		return
	}
	cp := append([]string(nil), guildIDs...)
	now := time.Now()
	g.userGuildsMu.Lock()
	defer g.userGuildsMu.Unlock()
	if g.userGuildsCache == nil {
		g.userGuildsCache = make(map[string]cachedUserGuilds)
	}
	if _, exists := g.userGuildsCache[userID]; !exists && len(g.userGuildsCache) >= userGuildsCacheMaxSize {
		for k, v := range g.userGuildsCache {
			if now.After(v.expiresAt) {
				delete(g.userGuildsCache, k)
			}
		}
		if len(g.userGuildsCache) >= userGuildsCacheMaxSize {
			evictTarget := userGuildsCacheMaxSize / 10
			if evictTarget < 1 {
				evictTarget = 1
			}
			for k := range g.userGuildsCache {
				delete(g.userGuildsCache, k)
				evictTarget--
				if evictTarget <= 0 {
					break
				}
			}
		}
	}
	g.userGuildsCache[userID] = cachedUserGuilds{
		guildIDs:  cp,
		expiresAt: now.Add(userGuildsCacheTTL),
	}
}

func (g *Gateway) invalidateUserGuildsCache(userID string) {
	userID = strings.TrimSpace(userID)
	if g == nil || userID == "" {
		return
	}
	g.userGuildsMu.Lock()
	delete(g.userGuildsCache, userID)
	g.userGuildsMu.Unlock()
}

func (g *Gateway) listUserJoinedGuildIDsCached(ctx context.Context, userID string) ([]string, error) {
	userID = strings.TrimSpace(userID)
	if g == nil || g.guildMemberships == nil || userID == "" {
		return nil, nil
	}
	if cached, ok := g.getCachedUserGuilds(userID); ok {
		return cached, nil
	}
	joinedIDs, err := g.guildMemberships.ListJoinedGuildIDs(ctx, userID)
	if err != nil {
		return nil, err
	}
	g.setCachedUserGuilds(userID, joinedIDs)
	return joinedIDs, nil
}

func (g *Gateway) fanoutPresence(rec events.PresenceRecord) {
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return
	}
	targets := make([]*clientConn, 0, len(g.watchers[rec.UserID]))
	for conn := range g.watchers[rec.UserID] {
		targets = append(targets, conn)
	}
	hasGuildWatchers := len(g.guildWatchers) > 0
	g.mu.RUnlock()
	for _, conn := range targets {
		conn.queuePresence(rec)
	}
	if hasGuildWatchers && g.guildMemberships != nil && rec.UserID != "" {
		if cachedIDs, ok := g.getCachedUserGuilds(rec.UserID); ok {
			if len(cachedIDs) > 0 {
				g.fanoutPresenceToGuilds(cachedIDs, rec, nil)
			}
			return
		}
		if g.guildPresSem != nil {
			select {
			case g.guildPresSem <- struct{}{}:
			default:
				return
			}
		}
		r := rec
		safe.Go(g.baseCtx(), g.log, "ws-guild-pres-pubsub", g.onPanic, func(context.Context) {
			if g.guildPresSem != nil {
				defer func() { <-g.guildPresSem }()
			}
			ctx, cancel := backgroundRPCCtx("ws-guild-pres-ps", r.UserID, 2*time.Second)
			defer cancel()
			if joinedIDs, err := g.listUserJoinedGuildIDsCached(ctx, r.UserID); err == nil && len(joinedIDs) > 0 {
				g.fanoutPresenceToGuilds(joinedIDs, r, nil)
			}
		})
	}
}

func (g *Gateway) fanoutPresenceToGuilds(guildIDs []string, rec events.PresenceRecord, excludeConn *clientConn) {
	if g == nil || rec.UserID == "" || len(guildIDs) == 0 {
		return
	}
	g.mu.RLock()
	if g.closed || len(g.guildWatchers) == 0 {
		g.mu.RUnlock()
		return
	}
	seen := make(map[*clientConn]struct{})
	targets := make([]*clientConn, 0)
	for _, rawGID := range guildIDs {
		gid := strings.TrimSpace(rawGID)
		if gid == "" {
			continue
		}
		for conn := range g.guildWatchers[gid] {
			if conn == nil || conn == excludeConn {
				continue
			}
			if _, dup := seen[conn]; dup {
				continue
			}
			seen[conn] = struct{}{}
			targets = append(targets, conn)
		}
	}
	g.mu.RUnlock()
	for _, conn := range targets {
		conn.queuePresence(rec)
	}
}

func (g *Gateway) fanoutGuildEvent(guildID string, rawEnv []byte, hasFilter bool, allowedUserIDs []string) {
	if guildID == "" || len(rawEnv) == 0 {
		return
	}
	var allowedSet map[string]struct{}
	if hasFilter {
		if len(allowedUserIDs) == 0 {
			return
		}
		allowedSet = make(map[string]struct{}, len(allowedUserIDs))
		for _, raw := range allowedUserIDs {
			if uid := strings.TrimSpace(raw); uid != "" {
				allowedSet[uid] = struct{}{}
			}
		}
		if len(allowedSet) == 0 {
			return
		}
	}
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return
	}
	targets := make([]*clientConn, 0, len(g.guildWatchers[guildID]))
	for conn := range g.guildWatchers[guildID] {
		if hasFilter {
			if _, ok := allowedSet[conn.userID]; !ok {
				continue
			}
		}
		targets = append(targets, conn)
	}
	g.mu.RUnlock()
	for _, conn := range targets {
		conn.enqueue(rawEnv)
	}
}

func (g *Gateway) broadcastRaw(raw []byte) {
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return
	}
	for _, userConns := range g.conns {
		for _, conn := range userConns {
			conn.enqueue(raw)
		}
	}
	g.mu.RUnlock()

	if g.presenceAuth != nil && bytes.Contains(raw, []byte(events.TypeOrgTreeUpdated)) {
		var env events.Envelope
		if json.Unmarshal(raw, &env) == nil && env.Type == events.TypeOrgTreeUpdated {
			g.scheduleOrgWatchPrune()
		}
	}
}

func shouldDeliverSessionKick(c *clientConn, kick events.SessionKickedPayload) bool {
	if len(kick.TargetSessionIDs) > 0 {
		for _, tid := range kick.TargetSessionIDs {
			if tid != "" && c.sessionID == tid {
				return true
			}
		}
		return false
	}
	if kick.KeepSessionID != "" {
		return c.sessionID != kick.KeepSessionID
	}
	return true
}

func (g *Gateway) closeWithKick(target *clientConn, reason string) {
	if target == nil {
		return
	}
	if reason == "" {
		reason = model.RevokeReasonDuplicatedLogin
	}
	if target.ws != nil {
		_ = target.ws.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(closeCodeKicked, reason),
			time.Now().Add(2*time.Second),
		)
	}
	target.closeSignal()
	if target.ws != nil {
		_ = target.ws.Close()
	}
}

func (g *Gateway) closeSuperseded(target *clientConn) {
	if target == nil {
		return
	}
	if target.ws != nil {
		_ = target.ws.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, "superseded"),
			time.Now().Add(time.Second),
		)
		_ = target.ws.Close()
	}
	target.closeSignal()
}

func (g *Gateway) deliverToUser(userID string, raw []byte) {
	g.deliverToUserRouted(userID, raw, nil, nil)
}

func (g *Gateway) deliverToUserRouted(userID string, raw []byte, targetSessionIDs, excludeSessionIDs []string) {
	var env events.Envelope
	if json.Unmarshal(raw, &env) != nil {
		return
	}
	var kickPayload events.SessionKickedPayload
	isKick := env.Type == events.TypeSessionKicked
	outboundRaw := raw
	kickReason := ""
	if strings.HasPrefix(env.Type, "session.") {
		var err error
		kickPayload, err = events.DecodeSessionEvent(raw)
		if err != nil {
			return
		}
	}
	if isKick {
		kickReason = kickPayload.Reason
		ts := env.TimestampMs
		if ts == 0 {
			ts = time.Now().UnixMilli()
		}
		outboundRaw = events.KickNotice(kickReason, ts)
	}

	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return
	}
	userConns := make([]*clientConn, 0, len(g.conns[userID]))
	for _, c := range g.conns[userID] {
		userConns = append(userConns, c)
	}
	g.mu.RUnlock()

	if env.Type == events.TypeContactRelationUpdated && g.presenceAuth != nil && len(userConns) > 0 {
		g.scheduleUserWatchPrune(userID, userConns)
	}
	if env.Type == events.TypeGuildJoined || env.Type == events.TypeGuildLeft {
		g.bumpUserGuildEpoch(userID)
		g.invalidateUserGuildsCache(userID)
	}
	if len(userConns) > 0 && (env.Type == events.TypeGuildJoined || env.Type == events.TypeGuildLeft) {
		var guildPayload struct {
			GuildID string `json:"guildId"`
		}
		if json.Unmarshal(env.Payload, &guildPayload) == nil {
			gid := strings.TrimSpace(guildPayload.GuildID)
			if gid != "" {
				connsCopy := append([]*clientConn(nil), userConns...)
				if env.Type == events.TypeGuildJoined {
					uid := userID
					safe.Go(g.baseCtx(), g.log, "ws-guild-attach", g.onPanic, func(context.Context) {
						g.attachGuildToUserConns(uid, gid, connsCopy)
					})
				} else {
					g.detachGuildFromUserConns(userID, gid, connsCopy)
					if g.presenceAuth != nil {
						g.scheduleUserWatchPrune(userID, connsCopy)
					}
				}
			}
		}
	}

	for _, c := range userConns {
		if len(targetSessionIDs) > 0 && (c.sessionID == "" || !slices.Contains(targetSessionIDs, c.sessionID)) {
			continue
		}
		if len(excludeSessionIDs) > 0 && c.sessionID != "" && slices.Contains(excludeSessionIDs, c.sessionID) {
			continue
		}
		if isKick && !shouldDeliverSessionKick(c, kickPayload) {
			continue
		}
		c.enqueue(outboundRaw)
		if isKick {
			target := c
			reason := kickReason
			safe.Go(g.baseCtx(), g.log, "ws-kick-close", g.onPanic, func(context.Context) {
				timer := time.NewTimer(150 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-g.baseCtx().Done():
				case <-target.closeCh:
				case <-timer.C:
				}
				g.closeWithKick(target, reason)
			})
		}
	}
}

func (g *Gateway) addWatcherLocked(targetUserID string, conn *clientConn) {
	if targetUserID == "" {
		return
	}
	if g.watchers == nil {
		g.watchers = make(map[string]map[*clientConn]struct{})
	}
	set := g.watchers[targetUserID]
	if set == nil {
		set = make(map[*clientConn]struct{})
		g.watchers[targetUserID] = set
	}
	set[conn] = struct{}{}
}

func (g *Gateway) removeWatcherLocked(targetUserID string, conn *clientConn) {
	if set, ok := g.watchers[targetUserID]; ok {
		delete(set, conn)
		if len(set) == 0 {
			delete(g.watchers, targetUserID)
		}
	}
}

func (g *Gateway) addGuildWatcherLocked(guildID string, conn *clientConn) {
	if guildID == "" {
		return
	}
	if g.guildWatchers == nil {
		g.guildWatchers = make(map[string]map[*clientConn]struct{})
	}
	set := g.guildWatchers[guildID]
	if set == nil {
		set = make(map[*clientConn]struct{})
		g.guildWatchers[guildID] = set
	}
	set[conn] = struct{}{}
}

func (g *Gateway) removeGuildWatcherLocked(guildID string, conn *clientConn) {
	if set, ok := g.guildWatchers[guildID]; ok {
		delete(set, conn)
		if len(set) == 0 {
			delete(g.guildWatchers, guildID)
		}
	}
}

func isSingleActivePlatformGroup(group string) bool {
	return group == model.PlatformGroupDesktop || group == model.PlatformGroupMobile
}

func backgroundRPCCtx(prefix string, userID string, timeout time.Duration) (context.Context, context.CancelFunc) {
	opID := prefix + "-" + uuid.New().String()[:12]
	ctx := reqctx.WithContext(context.Background(), reqctx.RequestContext{
		OperationID: opID,
		UserID:      userID,
	})
	return context.WithTimeout(ctx, timeout)
}

func (g *Gateway) notifySessionDevicesChanged(userID, trigger, platform string) {
	if g == nil || g.eventHub == nil || g.sessions == nil || userID == "" {
		return
	}
	ctx, cancel := backgroundRPCCtx("ws-dev", userID, 3*time.Second)
	defer cancel()
	resp, err := g.sessions.ListUserSessions(ctx, &dto.ListUserSessionsReq{
		UserID: userID,
	})
	if err != nil {
		logger.FromContext(ctx, g.log).Warn("ws notifySessionDevicesChanged ListUserSessions failed",
			zap.Error(err),
			zap.String("userID", userID),
			zap.String("trigger", trigger),
		)
		return
	}
	if resp == nil {
		return
	}
	sessions := resp.Sessions
	if sessions == nil {
		sessions = []dto.SessionDTO{}
	}
	_ = g.eventHub.PublishSessionDevicesChanged(ctx, userID, map[string]any{
		"activeSessions":  sessions,
		"trigger":         trigger,
		"changedPlatform": platform,
	})
}

func (g *Gateway) registerConn(conn *clientConn) ([]*clientConn, <-chan struct{}, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, nil, false
	}
	if g.conns == nil {
		g.conns = make(map[string]map[string]*clientConn)
	}
	if g.conns[conn.userID] == nil {
		g.conns[conn.userID] = make(map[string]*clientConn)
	}
	var stale []*clientConn
	for _, existing := range g.conns[conn.userID] {
		if existing.id == conn.id {
			continue
		}
		sameSession := existing.sessionID == conn.sessionID
		sameExclusiveGroup := conn.sessionID != "" &&
			existing.sessionID != "" &&
			existing.sessionID != conn.sessionID &&
			isSingleActivePlatformGroup(conn.platformGroup) &&
			existing.platformGroup == conn.platformGroup
		if sameSession || sameExclusiveGroup {
			stale = append(stale, existing)
		}
	}
	g.conns[conn.userID][conn.id] = conn
	conn.indexedWatches = map[string]struct{}{conn.userID: {}}
	g.addWatcherLocked(conn.userID, conn)
	g.updateConnMetricLocked()
	return stale, g.subReady, true
}

func (g *Gateway) unregisterConn(conn *clientConn) {
	g.mu.Lock()
	closed := g.closed
	for tid := range conn.indexedWatches {
		g.removeWatcherLocked(tid, conn)
	}
	conn.indexedWatches = nil
	for gid := range conn.indexedGuilds {
		g.removeGuildWatcherLocked(gid, conn)
	}
	conn.indexedGuilds = nil
	hasRemainingLocalConns := false
	if m, ok := g.conns[conn.userID]; ok {
		delete(m, conn.id)
		if len(m) == 0 {
			delete(g.conns, conn.userID)
			delete(g.userGuildEpoch, conn.userID)
		} else {
			hasRemainingLocalConns = true
		}
	}
	g.updateConnMetricLocked()
	g.mu.Unlock()
	if g.eventHub != nil {
		_ = g.eventHub.ClearConnection(context.Background(), conn.userID, conn.id)
		if !closed && conn.sessionID != "" {
			uid, plat := conn.userID, conn.platform
			safe.Go(g.baseCtx(), g.log, "ws-devices-offline", g.onPanic, func(context.Context) {
				g.notifySessionDevicesChanged(uid, "offline", plat)
			})
		}
	}
	if !closed && g.rdb == nil && g.guildMemberships != nil && conn.userID != "" {
		presCtx, cancel := backgroundRPCCtx("ws-guild-pres", conn.userID, 2*time.Second)
		var (
			rec     events.PresenceRecord
			haveRec bool
		)
		if g.eventHub != nil {
			if fetched, err := g.eventHub.GetPresence(presCtx, conn.userID); err == nil {
				rec = fetched
				haveRec = true
			}
		} else {
			if hasRemainingLocalConns {
				rec = events.SynthesizePresence(conn.userID, true, events.PresenceOnline, "", time.Now().UnixMilli())
			} else {
				rec = events.SynthesizePresence(conn.userID, false, events.PresenceOffline, "", time.Now().UnixMilli())
			}
			haveRec = true
		}
		if haveRec {
			if joinedIDs, err := g.listUserJoinedGuildIDsCached(presCtx, conn.userID); err == nil && len(joinedIDs) > 0 {
				g.fanoutPresenceToGuilds(joinedIDs, rec, nil)
			}
		}
		cancel()
	}
}

func extractCallerIdentity(c *gin.Context) reqctx.RequestContext {
	rc := reqctx.FromContext(c.Request.Context())
	if strings.TrimSpace(rc.UserID) == "" {
		rc.UserID = strings.TrimSpace(c.GetString(ctxUserIDKey))
	}
	if strings.TrimSpace(rc.SessionID) == "" {
		rc.SessionID = strings.TrimSpace(c.GetString(ctxSessionIDKey))
	}
	if strings.TrimSpace(rc.DeviceID) == "" {
		rc.DeviceID = strings.TrimSpace(c.GetString(ctxDeviceIDKey))
	}
	if strings.TrimSpace(rc.Platform) == "" {
		rc.Platform = strings.TrimSpace(c.GetString(ctxPlatformKey))
	}
	if strings.TrimSpace(rc.PlatformGroup) == "" {
		rc.PlatformGroup = strings.TrimSpace(c.GetString(ctxPlatformGroupKey))
	}
	if strings.TrimSpace(rc.OperationID) == "" {
		rc.OperationID = strings.TrimSpace(c.GetString(ctxOperationIDKey))
	}
	if strings.TrimSpace(rc.OperationID) == "" {
		rc.OperationID = strings.TrimSpace(c.GetHeader("operationID"))
	}
	return rc
}

// HandleEvents handles GET /ws/events?since_seq=<int64> with token authenticated prior to upgrade.
func (g *Gateway) HandleEvents(c *gin.Context) {
	rc := extractCallerIdentity(c)
	userID := strings.TrimSpace(rc.UserID)
	sessionID := strings.TrimSpace(rc.SessionID)
	if userID == "" || sessionID == "" {
		c.AbortWithStatus(http.StatusUnauthorized)
		return
	}
	if g.isClosed() {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	userToken := strings.TrimSpace(c.GetHeader("token"))
	sinceSeq, _ := strconv.ParseInt(c.Query("since_seq"), 10, 64)

	// Clear HTTP-layer read/write deadlines before WebSocket hijack so long-lived WS connections
	// are governed exclusively by pongWait/writeWait rather than the 30s public HTTP budget.
	respCtrl := http.NewResponseController(c.Writer)
	_ = respCtrl.SetReadDeadline(time.Time{})
	_ = respCtrl.SetWriteDeadline(time.Time{})

	wsConn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		logger.FromContext(c.Request.Context(), g.log).Warn("ws upgrade failed", zap.Error(err))
		return
	}

	conn := &clientConn{
		id:            uuid.New().String()[:12],
		userID:        userID,
		token:         userToken,
		sessionID:     sessionID,
		deviceID:      strings.TrimSpace(rc.DeviceID),
		platform:      strings.TrimSpace(rc.Platform),
		platformGroup: strings.TrimSpace(rc.PlatformGroup),
		ws:            wsConn,
		sendCh:        make(chan []byte, 128),
		closeCh:       make(chan struct{}),
		log:           g.log,
		fixedWatch:    make(map[string]struct{}),
		viewportWatch: make(map[string]struct{}),
		manualState:   events.PresenceOnline,
		handshaking:   true,
	}

	stale, subReady, ok := g.registerConn(conn)
	if !ok {
		conn.closeSignal()
		_ = wsConn.Close()
		return
	}
	if subReady != nil {
		select {
		case <-subReady:
		case <-time.After(2 * time.Second):
		}
	}
	for _, old := range stale {
		target := old
		if conn.sessionID != "" && target.sessionID == conn.sessionID {
			safe.Go(g.baseCtx(), g.log, "ws-supersede-close", g.onPanic, func(context.Context) {
				g.closeSuperseded(target)
			})
		} else if (target.token != "" && target.token != conn.token) ||
			(conn.sessionID != "" && target.sessionID != "" && target.sessionID != conn.sessionID &&
				isSingleActivePlatformGroup(conn.platformGroup) &&
				target.platformGroup == conn.platformGroup) {
			kickRaw := events.KickNotice(model.RevokeReasonDuplicatedLogin, time.Now().UnixMilli())
			target.enqueue(kickRaw)
			safe.Go(g.baseCtx(), g.log, "ws-group-kick-close", g.onPanic, func(context.Context) {
				timer := time.NewTimer(100 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-g.baseCtx().Done():
				case <-target.closeCh:
				case <-timer.C:
				}
				g.closeWithKick(target, model.RevokeReasonDuplicatedLogin)
			})
		} else {
			safe.Go(g.baseCtx(), g.log, "ws-stale-close", g.onPanic, func(context.Context) {
				g.closeSuperseded(target)
			})
		}
	}

	opID := strings.TrimSpace(rc.OperationID)
	if opID == "" {
		opID = "ws-" + conn.id
	}
	rc.OperationID = opID
	ctx := reqctx.WithContext(context.Background(), rc)

	var (
		selfPres      events.PresenceRecord
		missed        []events.Envelope
		latestSeq     int64
		resetRequired = sinceSeq <= 0
	)
	if g.eventHub != nil {
		selfPres, _ = g.eventHub.SetConnectionOnlineWithSession(ctx, userID, conn.id, g.gatewayID, conn.sessionID, events.PresenceOnline)
		var listErr error
		missed, latestSeq, resetRequired, listErr = g.eventHub.ListSince(ctx, userID, sinceSeq)
		if listErr != nil {
			logger.FromContext(ctx, g.log).Warn("ws handshake ListSince failed; closing connection for client retry",
				zap.Error(listErr),
				zap.String("userID", userID),
				zap.Int64("sinceSeq", sinceSeq),
			)
			g.unregisterConn(conn)
			_ = wsConn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseInternalServerErr, "event sync unavailable"),
				time.Now().Add(2*time.Second),
			)
			conn.closeSignal()
			_ = wsConn.Close()
			return
		}
	}

	var activeCall *dto.CallSessionDTO
	if g.calls != nil {
		if resp, cErr := g.calls.GetActiveIncomingCall(ctx, &dto.GetActiveIncomingCallReq{UserID: userID}); cErr == nil && resp != nil {
			activeCall = resp.Session
		}
	}

	var activeSessions []dto.SessionDTO
	if g.sessions != nil {
		if resp, sErr := g.sessions.ListUserSessions(ctx, &dto.ListUserSessionsReq{
			UserID:           userID,
			CurrentSessionID: conn.sessionID,
		}); sErr == nil && resp != nil {
			activeSessions = resp.Sessions
		}
	}

	if g.guildMemberships != nil {
		for attempt := 0; attempt < 2; attempt++ {
			epoch := g.currentUserGuildEpoch(userID)
			joinedIDs, gErr := g.guildMemberships.ListJoinedGuildIDs(ctx, userID)
			if gErr != nil {
				logger.FromContext(ctx, g.log).Warn("ws handshake ListJoinedGuildIDs failed",
					zap.Error(gErr),
					zap.String("userID", userID),
				)
				break
			}
			desiredGuilds := make(map[string]struct{}, len(joinedIDs))
			for _, gid := range normalizeCappedWatchIDs(joinedIDs, maxGuildWatch) {
				desiredGuilds[gid] = struct{}{}
			}
			if !g.syncConnGuildWatchersIfEpoch(conn, desiredGuilds, epoch) {
				continue
			}
			g.setCachedUserGuilds(userID, joinedIDs)
			if len(joinedIDs) > 0 {
				onlineRec := selfPres
				if onlineRec.UserID == "" || onlineRec.Status == "" {
					onlineRec = events.SynthesizePresence(userID, true, events.PresenceOnline, "", time.Now().UnixMilli())
				}
				g.fanoutPresenceToGuilds(joinedIDs, onlineRec, conn)
			}
			break
		}
	}

	helloPayloadMap := map[string]any{
		"serverTimeMs":       time.Now().UnixMilli(),
		"latestSeq":          latestSeq,
		"syncResetRequired":  resetRequired,
		"missedEvents":       missed,
		"activeIncomingCall": activeCall,
		"selfPresence":       selfPres,
	}
	if activeSessions != nil {
		helloPayloadMap["activeSessions"] = activeSessions
	}
	helloPayload, _ := json.Marshal(helloPayloadMap)
	helloEnv, _ := json.Marshal(events.Envelope{
		Type:        events.TypeHelloOK,
		Seq:         latestSeq,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     helloPayload,
	})
	if !conn.completeHandshake(helloEnv, latestSeq) {
		g.unregisterConn(conn)
		conn.closeSignal()
		_ = wsConn.Close()
		return
	}
	if conn.sessionID != "" {
		if recoverer, ok := g.calls.(pendingAcceptedCallRecoverer); ok {
			if rawPayload, rErr := recoverer.PeekPendingAcceptedCall(ctx, userID, conn.sessionID); rErr == nil && len(rawPayload) > 0 {
				if acceptedEnv, mErr := json.Marshal(events.Envelope{
					Type:        events.TypeCallAccepted,
					TimestampMs: time.Now().UnixMilli(),
					Payload:     rawPayload,
				}); mErr == nil {
					conn.enqueue(acceptedEnv)
				}
			}
		}
	}
	if conn.sessionID != "" && len(activeSessions) > 1 {
		plat := conn.platform
		safe.Go(ctx, g.log, "ws-devices-online", g.onPanic, func(context.Context) {
			g.notifySessionDevicesChanged(userID, "online", plat)
		})
	}

	safe.Go(ctx, g.log, "ws-write-loop", g.onPanic, func(context.Context) {
		g.writeLoop(conn)
	})
	g.readLoop(conn)
}

func (g *Gateway) writeLoop(conn *clientConn) {
	ticker := time.NewTicker(presenceBatchTick)
	defer func() {
		ticker.Stop()
		if conn.ws != nil {
			_ = conn.ws.Close()
		}
	}()
	for {
		select {
		case <-g.baseCtx().Done():
			return
		case <-conn.closeCh:
			return
		case raw := <-conn.sendCh:
			if g.isClosed() {
				conn.closeSignal()
				return
			}
			_ = conn.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.ws.WriteMessage(websocket.TextMessage, raw); err != nil {
				conn.closeSignal()
				return
			}
		case <-ticker.C:
			if g.isClosed() {
				conn.closeSignal()
				return
			}
			// Drain any queued outbound envelopes first so hello_ok and ordered events
			// always precede coalesced presence batches on the wire.
			drainErr := false
		drainQueued:
			for {
				select {
				case queued := <-conn.sendCh:
					_ = conn.ws.SetWriteDeadline(time.Now().Add(writeWait))
					if err := conn.ws.WriteMessage(websocket.TextMessage, queued); err != nil {
						conn.closeSignal()
						drainErr = true
						break drainQueued
					}
				default:
					break drainQueued
				}
			}
			if drainErr {
				return
			}
			batch := conn.drainPresence()
			if len(batch) == 0 {
				continue
			}
			payload, err := json.Marshal(map[string]any{"items": batch})
			if err != nil {
				continue
			}
			raw, err := json.Marshal(events.Envelope{
				Type:        events.TypePresenceChangedBatch,
				TimestampMs: time.Now().UnixMilli(),
				Payload:     payload,
			})
			if err != nil {
				continue
			}
			_ = conn.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.ws.WriteMessage(websocket.TextMessage, raw); err != nil {
				conn.closeSignal()
				return
			}
		}
	}
}

func wsKickReasonFromErr(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errs.ErrAccountDisabled.Is(err):
		return model.RevokeReasonAccountDisabled
	case errs.ErrPasswordChanged.Is(err):
		return model.RevokeReasonPasswordChanged
	case errs.ErrKickOffMeeting.Is(err):
		return model.RevokeReasonDuplicatedLogin
	case errs.ErrRefreshTokenReuse.Is(err):
		return model.RevokeReasonReuseDetected
	case errs.ErrSessionRevoked.Is(err):
		return model.RevokeReasonTokenRevoked
	case errs.ErrRefreshTokenExpired.Is(err):
		return "session_expired"
	default:
		return ""
	}
}

func (g *Gateway) checkHeartbeatSession(ctx context.Context, conn *clientConn) string {
	if g == nil || conn == nil {
		return ""
	}
	if conn.sessionID == "" {
		return model.RevokeReasonTokenRevoked
	}
	if g.rdb != nil {
		sessEntry, epochEntry, rErr := redisrepo.GetSessionAndUserEpochDirect(ctx, g.rdb, conn.sessionID, conn.userID)
		if rErr == nil {
			if epochEntry != nil && epochEntry.Status == model.UserStatusDisabled {
				return model.RevokeReasonAccountDisabled
			}
			if sessEntry != nil {
				if model.IsRetiredLegacySession(sessEntry.DeviceID, sessEntry.Platform, sessEntry.PlatformGroup, sessEntry.LegacySingleToken) {
					return model.RevokeReasonTokenRevoked
				}
				if sessEntry.UserID != "" && sessEntry.UserID != conn.userID {
					return model.RevokeReasonTokenRevoked
				}
				if sessEntry.Status != model.SessionStatusActive {
					if sessEntry.RevokedReason != "" {
						return sessEntry.RevokedReason
					}
					return model.RevokeReasonTokenRevoked
				}
				if epochEntry != nil && sessEntry.AuthEpoch != epochEntry.AuthEpoch {
					return model.RevokeReasonPasswordChanged
				}
				if sessEntry.ExpiresAtMs <= 0 || time.Now().UnixMilli() >= sessEntry.ExpiresAtMs {
					return "session_expired"
				}
				if epochEntry != nil {
					return ""
				}
				// epochEntry == nil (cache miss/eviction): fall through to ValidateSessionLiveness to verify and self-heal Redis.
			}
		}
	}
	if conn.sessionID != "" && g.sessions != nil {
		rc := reqctx.FromContext(ctx)
		if strings.TrimSpace(rc.OperationID) == "" {
			rc.OperationID = "ws-hb-" + uuid.New().String()[:12]
		}
		if strings.TrimSpace(rc.UserID) == "" {
			rc.UserID = conn.userID
		}
		rpcCtx := reqctx.WithContext(ctx, rc)
		if liveness, ok := g.sessions.(sessionLivenessValidator); ok {
			return wsKickReasonFromErr(liveness.ValidateSessionLiveness(rpcCtx, conn.userID, conn.sessionID))
		}
		if conn.token != "" {
			_, valErr := g.sessions.ValidateAccessToken(rpcCtx, &dto.ValidateAccessTokenReq{Token: conn.token})
			return wsKickReasonFromErr(valErr)
		}
	}
	return ""
}

func (g *Gateway) readLoop(conn *clientConn) {
	defer func() {
		conn.closeSignal()
		g.unregisterConn(conn)
		if conn.ws != nil {
			_ = conn.ws.Close()
		}
	}()
	conn.ws.SetReadLimit(maxInboundMsgBytes)
	_ = conn.ws.SetReadDeadline(time.Now().Add(pongWait))
	conn.ws.SetPongHandler(func(string) error {
		_ = conn.ws.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	for {
		_, data, err := conn.ws.ReadMessage()
		if err != nil {
			return
		}
		_ = conn.ws.SetReadDeadline(time.Now().Add(pongWait))
		var frame clientFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			continue
		}
		switch frame.Type {
		case "ping":
			if frame.ManualStatus != "" {
				conn.manualState = frame.ManualStatus
			}
			conn.pingCount++
			if conn.pingCount%3 == 0 {
				if g.rdb != nil || g.sessions != nil {
					checkCtx, cancel := backgroundRPCCtx("ws-hb", conn.userID, time.Second)
					kickReason := g.checkHeartbeatSession(checkCtx, conn)
					cancel()
					if kickReason != "" {
						kickEnv := events.KickNotice(kickReason, time.Now().UnixMilli())
						conn.enqueue(kickEnv)
						time.Sleep(80 * time.Millisecond)
						g.closeWithKick(conn, kickReason)
						return
					}
				}
			}
			rec, _, _ := g.eventHub.RefreshConnectionWithSession(context.Background(), conn.userID, conn.id, conn.sessionID, conn.manualState)
			payload, _ := json.Marshal(map[string]any{
				"serverTimeMs": time.Now().UnixMilli(),
				"selfPresence": rec,
			})
			pongRaw, _ := json.Marshal(events.Envelope{
				Type:        events.TypePong,
				TimestampMs: time.Now().UnixMilli(),
				Payload:     payload,
			})
			conn.enqueue(pongRaw)
		case "presence.watch":
			g.handlePresenceWatch(conn, frame)
		case "guild.watch":
			g.handleGuildWatch(conn, frame)
		case "call.accepted.ack":
			callID := strings.TrimSpace(frame.CallID)
			if callID == "" || len(callID) > maxAckCallIDLen || conn.sessionID == "" {
				continue
			}
			if recoverer, ok := g.calls.(pendingAcceptedCallRecoverer); ok {
				ackCtx, cancel := backgroundRPCCtx("ws-call-ack", conn.userID, 2*time.Second)
				if err := recoverer.AckPendingAcceptedCall(ackCtx, conn.userID, conn.sessionID, callID); err != nil {
					logger.FromContext(ackCtx, g.log).Warn("ws call.accepted.ack failed",
						zap.String("callID", callID),
						logger.SafeError(err),
					)
				}
				cancel()
			}
		}
	}
}

func normalizeCappedWatchIDs(raw []string, capLimit int) []string {
	if raw == nil {
		return nil
	}
	out := make([]string, 0, min(len(raw), capLimit))
	seen := make(map[string]struct{}, min(len(raw), capLimit))
	for _, id := range raw {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
		if len(out) >= capLimit {
			break
		}
	}
	return out
}

func (g *Gateway) syncConnWatchers(conn *clientConn, desired map[string]struct{}) {
	g.mu.Lock()
	if !g.closed && g.conns[conn.userID][conn.id] == conn {
		for oldID := range conn.indexedWatches {
			if _, keep := desired[oldID]; !keep {
				g.removeWatcherLocked(oldID, conn)
			}
		}
		for newID := range desired {
			if _, have := conn.indexedWatches[newID]; !have {
				g.addWatcherLocked(newID, conn)
			}
		}
		conn.indexedWatches = desired
	}
	g.mu.Unlock()
}

func (g *Gateway) scheduleUserWatchPrune(userID string, conns []*clientConn) {
	targets := make([]*clientConn, 0, len(conns))
	for _, conn := range conns {
		if conn != nil && conn.hasRemoteWatches() {
			targets = append(targets, conn)
		}
	}
	if len(targets) == 0 || g.isClosed() {
		return
	}
	safe.Go(g.baseCtx(), g.log, "ws-pres-prune-user", g.onPanic, func(ctx context.Context) {
		for _, conn := range targets {
			if ctx.Err() != nil || g.isClosed() {
				return
			}
			pruneCtx, cancel := backgroundRPCCtx("ws-pres-prune", userID, 2*time.Second)
			g.pruneUnauthorizedWatches(pruneCtx, conn)
			cancel()
		}
	})
}

func (g *Gateway) scheduleOrgWatchPrune() {
	if g == nil || g.presenceAuth == nil || g.isClosed() {
		return
	}
	g.orgPruneMu.Lock()
	if g.orgPruneRunning {
		g.orgPrunePending = true
		g.orgPruneMu.Unlock()
		return
	}
	g.orgPruneRunning = true
	g.orgPrunePending = false
	g.orgPruneMu.Unlock()

	safe.Go(g.baseCtx(), g.log, "ws-pres-prune-org", g.onPanic, func(ctx context.Context) {
		defer func() {
			g.orgPruneMu.Lock()
			reschedule := g.orgPrunePending && ctx.Err() == nil && !g.isClosed()
			g.orgPruneRunning = false
			g.orgPrunePending = false
			g.orgPruneMu.Unlock()
			if reschedule {
				g.scheduleOrgWatchPrune()
			}
		}()
		for {
			if ctx.Err() != nil || g.isClosed() {
				return
			}
			g.mu.RLock()
			var snapshot []*clientConn
			for _, userConns := range g.conns {
				for _, conn := range userConns {
					snapshot = append(snapshot, conn)
				}
			}
			g.mu.RUnlock()

			for _, conn := range snapshot {
				if ctx.Err() != nil || g.isClosed() {
					break
				}
				if !conn.hasRemoteWatches() {
					continue
				}
				pruneCtx, cancel := backgroundRPCCtx("ws-pres-prune-org", conn.userID, 2*time.Second)
				g.pruneUnauthorizedWatches(pruneCtx, conn)
				cancel()
			}

			g.orgPruneMu.Lock()
			if !g.orgPrunePending || ctx.Err() != nil || g.isClosed() {
				g.orgPruneRunning = false
				g.orgPrunePending = false
				g.orgPruneMu.Unlock()
				return
			}
			g.orgPrunePending = false
			g.orgPruneMu.Unlock()
		}
	})
}

func (g *Gateway) pruneUnauthorizedWatches(ctx context.Context, conn *clientConn) {
	if g == nil || g.presenceAuth == nil || conn == nil || conn.userID == "" {
		return
	}
	conn.watchMu.RLock()
	targets := make([]string, 0, len(conn.fixedWatch)+len(conn.viewportWatch))
	seen := make(map[string]struct{}, len(conn.fixedWatch)+len(conn.viewportWatch))
	for id := range conn.fixedWatch {
		if id != "" && id != conn.userID {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				targets = append(targets, id)
			}
		}
	}
	for id := range conn.viewportWatch {
		if id != "" && id != conn.userID {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				targets = append(targets, id)
			}
		}
	}
	conn.watchMu.RUnlock()
	if len(targets) == 0 {
		return
	}
	allowed, err := g.presenceAuth.FilterWatchablePresenceTargets(ctx, conn.userID, targets)
	if err != nil {
		return
	}
	if allowed == nil {
		allowed = map[string]struct{}{}
	}
	if g.guildMemberships != nil {
		coMembers, coErr := g.guildMemberships.FilterCoMemberUserIDs(ctx, conn.userID, targets)
		if coErr != nil {
			return
		}
		for id := range coMembers {
			allowed[id] = struct{}{}
		}
	}
	allowed[conn.userID] = struct{}{}

	conn.watchMu.Lock()
	changed := false
	for id := range conn.fixedWatch {
		if _, ok := allowed[id]; !ok {
			delete(conn.fixedWatch, id)
			changed = true
		}
	}
	for id := range conn.viewportWatch {
		if _, ok := allowed[id]; !ok {
			delete(conn.viewportWatch, id)
			changed = true
		}
	}
	desired := make(map[string]struct{}, 1+len(conn.fixedWatch)+len(conn.viewportWatch))
	desired[conn.userID] = struct{}{}
	for id := range conn.fixedWatch {
		desired[id] = struct{}{}
	}
	for id := range conn.viewportWatch {
		desired[id] = struct{}{}
	}
	conn.watchMu.Unlock()
	if changed {
		g.syncConnWatchers(conn, desired)
	}
}

func (g *Gateway) handlePresenceWatch(conn *clientConn, frame clientFrame) {
	fixedCandidates := normalizeCappedWatchIDs(frame.FixedUserIDs, maxFixedWatch)
	viewportCandidates := normalizeCappedWatchIDs(frame.UserIDs, maxViewportWatch)

	var allowed map[string]struct{}
	if g.presenceAuth != nil {
		allowed = map[string]struct{}{conn.userID: {}}
		allCandidates := make([]string, 0, len(fixedCandidates)+len(viewportCandidates))
		allCandidates = append(allCandidates, fixedCandidates...)
		allCandidates = append(allCandidates, viewportCandidates...)
		if len(allCandidates) > 0 {
			authCtx, cancel := backgroundRPCCtx("ws-pres-auth", conn.userID, 2*time.Second)
			filtered, err := g.presenceAuth.FilterWatchablePresenceTargets(authCtx, conn.userID, allCandidates)
			if err != nil {
				logger.FromContext(authCtx, g.log).Warn("ws presence.watch authorization failed; failing closed to self",
					zap.Error(err),
					zap.String("userID", conn.userID),
				)
			} else {
				for id := range filtered {
					allowed[id] = struct{}{}
				}
			}
			if g.guildMemberships != nil {
				coMembers, coErr := g.guildMemberships.FilterCoMemberUserIDs(authCtx, conn.userID, allCandidates)
				if coErr != nil {
					logger.FromContext(authCtx, g.log).Warn("ws presence.watch guild co-member lookup failed",
						zap.Error(coErr),
						zap.String("userID", conn.userID),
					)
				} else {
					for id := range coMembers {
						allowed[id] = struct{}{}
					}
				}
			}
			cancel()
		}
	}

	var queryIDs []string
	conn.watchMu.Lock()
	if frame.FixedUserIDs != nil {
		conn.fixedWatch = make(map[string]struct{}, len(fixedCandidates))
		for _, id := range fixedCandidates {
			if allowed != nil {
				if _, ok := allowed[id]; !ok {
					continue
				}
			}
			conn.fixedWatch[id] = struct{}{}
			queryIDs = append(queryIDs, id)
		}
	}
	if frame.UserIDs != nil {
		conn.viewportWatch = make(map[string]struct{}, len(viewportCandidates))
		for _, id := range viewportCandidates {
			if allowed != nil {
				if _, ok := allowed[id]; !ok {
					continue
				}
			}
			conn.viewportWatch[id] = struct{}{}
			queryIDs = append(queryIDs, id)
		}
	}
	desired := make(map[string]struct{}, 1+len(conn.fixedWatch)+len(conn.viewportWatch))
	if conn.userID != "" {
		desired[conn.userID] = struct{}{}
	}
	for id := range conn.fixedWatch {
		desired[id] = struct{}{}
	}
	for id := range conn.viewportWatch {
		desired[id] = struct{}{}
	}
	conn.watchMu.Unlock()

	g.syncConnWatchers(conn, desired)

	if len(queryIDs) > 0 && g.eventHub != nil {
		batch, err := g.eventHub.GetPresenceBatch(context.Background(), queryIDs)
		if err == nil {
			for _, rec := range batch {
				conn.queuePresence(rec)
			}
		}
	}
}

func (g *Gateway) currentUserGuildEpoch(userID string) uint64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.userGuildEpoch == nil {
		return 0
	}
	return g.userGuildEpoch[userID]
}

func (g *Gateway) bumpUserGuildEpoch(userID string) {
	if g == nil || userID == "" {
		return
	}
	g.mu.Lock()
	if g.userGuildEpoch == nil {
		g.userGuildEpoch = make(map[string]uint64)
	}
	g.userGuildEpoch[userID]++
	g.mu.Unlock()
}

func (g *Gateway) syncConnGuildWatchers(conn *clientConn, desired map[string]struct{}) {
	g.mu.Lock()
	if !g.closed && g.conns[conn.userID][conn.id] == conn {
		for oldID := range conn.indexedGuilds {
			if _, keep := desired[oldID]; !keep {
				g.removeGuildWatcherLocked(oldID, conn)
			}
		}
		for newID := range desired {
			if _, have := conn.indexedGuilds[newID]; !have {
				g.addGuildWatcherLocked(newID, conn)
			}
		}
		conn.indexedGuilds = desired
	}
	g.mu.Unlock()
}

func (g *Gateway) syncConnGuildWatchersIfEpoch(conn *clientConn, desired map[string]struct{}, expectedEpoch uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || g.conns[conn.userID][conn.id] != conn {
		return true
	}
	if g.userGuildEpoch != nil && g.userGuildEpoch[conn.userID] != expectedEpoch {
		return false
	}
	for oldID := range conn.indexedGuilds {
		if _, keep := desired[oldID]; !keep {
			g.removeGuildWatcherLocked(oldID, conn)
		}
	}
	for newID := range desired {
		if _, have := conn.indexedGuilds[newID]; !have {
			g.addGuildWatcherLocked(newID, conn)
		}
	}
	conn.indexedGuilds = desired
	return true
}

func (g *Gateway) attachGuildToUserConns(userID, guildID string, conns []*clientConn) {
	if g == nil || userID == "" || guildID == "" || len(conns) == 0 {
		return
	}
	epoch := g.currentUserGuildEpoch(userID)
	if g.guildMemberships != nil {
		authCtx, cancel := backgroundRPCCtx("ws-guild-join", userID, 2*time.Second)
		allowed, err := g.guildMemberships.FilterMemberGuildIDs(authCtx, userID, []string{guildID})
		cancel()
		if err != nil {
			return
		}
		if _, ok := allowed[guildID]; !ok {
			return
		}
	}
	g.mu.Lock()
	if !g.closed && (g.userGuildEpoch == nil || g.userGuildEpoch[userID] == epoch) {
		for _, conn := range conns {
			if conn == nil || g.conns[userID][conn.id] != conn {
				continue
			}
			if conn.indexedGuilds == nil {
				conn.indexedGuilds = make(map[string]struct{})
			}
			if len(conn.indexedGuilds) >= maxGuildWatch {
				continue
			}
			if _, have := conn.indexedGuilds[guildID]; !have {
				conn.indexedGuilds[guildID] = struct{}{}
				g.addGuildWatcherLocked(guildID, conn)
			}
		}
	}
	g.mu.Unlock()
}

func (g *Gateway) detachGuildFromUserConns(userID, guildID string, conns []*clientConn) {
	if g == nil || userID == "" || guildID == "" {
		return
	}
	g.mu.Lock()
	if !g.closed {
		if g.userGuildEpoch == nil {
			g.userGuildEpoch = make(map[string]uint64)
		}
		g.userGuildEpoch[userID]++
		targets := conns
		if len(targets) == 0 {
			for _, c := range g.conns[userID] {
				targets = append(targets, c)
			}
		}
		for _, conn := range targets {
			if conn == nil || g.conns[userID][conn.id] != conn || conn.indexedGuilds == nil {
				continue
			}
			if _, have := conn.indexedGuilds[guildID]; have {
				delete(conn.indexedGuilds, guildID)
				g.removeGuildWatcherLocked(guildID, conn)
			}
		}
	}
	g.mu.Unlock()
}

func (g *Gateway) handleGuildWatch(conn *clientConn, frame clientFrame) {
	if g == nil || conn == nil || conn.userID == "" {
		return
	}
	rawIDs := frame.GuildIDs
	if len(rawIDs) == 0 && len(frame.GuildIDsAlt) > 0 {
		rawIDs = frame.GuildIDsAlt
	}
	candidates := normalizeCappedWatchIDs(rawIDs, maxGuildWatch)
	if len(candidates) == 0 || g.guildMemberships == nil {
		g.syncConnGuildWatchers(conn, map[string]struct{}{})
		return
	}
	for attempt := 0; attempt < 2; attempt++ {
		epoch := g.currentUserGuildEpoch(conn.userID)
		authCtx, cancel := backgroundRPCCtx("ws-guild-watch", conn.userID, 2*time.Second)
		allowed, err := g.guildMemberships.FilterMemberGuildIDs(authCtx, conn.userID, candidates)
		cancel()
		if err != nil {
			logger.FromContext(authCtx, g.log).Warn("ws guild.watch authorization failed; failing closed",
				zap.Error(err),
				zap.String("userID", conn.userID),
			)
			g.syncConnGuildWatchers(conn, map[string]struct{}{})
			return
		}
		desired := make(map[string]struct{}, len(candidates))
		for _, gid := range candidates {
			if _, ok := allowed[gid]; ok {
				desired[gid] = struct{}{}
			}
		}
		if g.syncConnGuildWatchersIfEpoch(conn, desired, epoch) {
			return
		}
	}
	// Concurrent membership invalidations raced twice; fail closed until client retries.
	g.syncConnGuildWatchers(conn, map[string]struct{}{})
}

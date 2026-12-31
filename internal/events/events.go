// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	MaxInboxEvents          = 500
	InboxTTL                = 7 * 24 * time.Hour
	UserPubSubShards        = 16
	UserShardChannelPrefix  = "om:pubsub:user:shard:"
	GuildPubSubShards       = 16
	GuildShardChannelPrefix = "om:pubsub:guild:shard:"

	TypeHelloOK                = "hello_ok"
	TypePong                   = "pong"
	TypeSessionKicked          = "session.kicked"
	TypeSessionDevicesChanged  = "session.devices_changed"
	TypeContactRelationUpdated = "contact.relation_updated"
	TypeContactRequestReceived = "contact.request_received"
	TypeContactRequestHandled  = "contact.request_handled"
	TypeOrgTreeUpdated         = "org.tree_updated"
	TypeMeetingInvited         = "meeting.invited"
	TypePresenceChangedBatch   = "presence.changed_batch"
	TypeCallIncoming           = "call.incoming"
	TypeCallAccepted           = "call.accepted"
	TypeCallRejected           = "call.rejected"
	TypeCallCancelled          = "call.cancelled"
	TypeCallTimeout            = "call.timeout"
	TypeCallHandledElsewhere   = "call.handled_elsewhere"

	// Community server (guild), channel messaging, voice presence, and 1v1 DM events (v1.1.0).
	TypeGuildJoined            = "guild.joined"
	TypeGuildLeft              = "guild.left"
	TypeGuildStructureUpdated  = "guild.structure_updated"
	TypeGuildMemberRoleUpdated = "guild.member_role_updated"
	TypeDmMessageCreated       = "dm.message_created"
	TypeGuildVoiceStateUpdated = "guild.voice_state_updated"
	TypeChannelMessageCreated  = "channel.message_created"
	TypeChannelMessageUpdated  = "channel.message_updated"
	TypeChannelMessageDeleted  = "channel.message_deleted"
)

// Envelope is the standard wire frame delivered over WebSocket and stored in the durable inbox.
type Envelope struct {
	Type        string          `json:"type"`
	Seq         int64           `json:"seq,omitempty"`
	TimestampMs int64           `json:"timestampMs"`
	Payload     json.RawMessage `json:"payload,omitempty"`
}

// UserShardIndex maps a userID deterministically onto [0, UserPubSubShards) via FNV-1a 32-bit.
func UserShardIndex(userID string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(userID))
	return int(h.Sum32() % UserPubSubShards)
}

// UserShardPubSubChannel returns the Redis Pub/Sub channel name for a shard index, wrapping out-of-range values.
func UserShardPubSubChannel(shard int) string {
	if shard < 0 || shard >= UserPubSubShards {
		shard = ((shard % UserPubSubShards) + UserPubSubShards) % UserPubSubShards
	}
	return UserShardChannelPrefix + strconv.Itoa(shard)
}

// UserShardPubSubChannels returns all 16 sharded user event Pub/Sub channel names.
func UserShardPubSubChannels() []string {
	out := make([]string, UserPubSubShards)
	for i := 0; i < UserPubSubShards; i++ {
		out[i] = UserShardPubSubChannel(i)
	}
	return out
}

// GuildShardIndex maps a guildID deterministically onto [0, GuildPubSubShards) via FNV-1a 32-bit.
func GuildShardIndex(guildID string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(guildID))
	return int(h.Sum32() % GuildPubSubShards)
}

// GuildShardPubSubChannel returns the Redis Pub/Sub channel name for a guild shard index.
func GuildShardPubSubChannel(shard int) string {
	if shard < 0 || shard >= GuildPubSubShards {
		shard = ((shard % GuildPubSubShards) + GuildPubSubShards) % GuildPubSubShards
	}
	return GuildShardChannelPrefix + strconv.Itoa(shard)
}

// GuildShardPubSubChannels returns all 16 sharded guild event Pub/Sub channel names.
func GuildShardPubSubChannels() []string {
	out := make([]string, GuildPubSubShards)
	for i := 0; i < GuildPubSubShards; i++ {
		out[i] = GuildShardPubSubChannel(i)
	}
	return out
}

// ShardedGuildEvent wraps a real-time guild broadcast Envelope with its target guildID
// and an optional allowed-user filter for restricted channels.
type ShardedGuildEvent struct {
	GuildID              string          `json:"guildId"`
	HasAllowedUserFilter bool            `json:"hasAllowedUserFilter,omitempty"`
	AllowedUserIDs       []string        `json:"allowedUserIds,omitempty"`
	Envelope             json.RawMessage `json:"envelope"`
}

// MarshalShardedGuildEvent serializes a guildID and encoded envelope into a sharded guild Pub/Sub payload.
func MarshalShardedGuildEvent(guildID string, rawEnv []byte) ([]byte, error) {
	return json.Marshal(ShardedGuildEvent{
		GuildID:  strings.TrimSpace(guildID),
		Envelope: json.RawMessage(rawEnv),
	})
}

// MarshalShardedGuildEventFiltered serializes a guildID, encoded envelope, and explicit allowed user list
// into a sharded guild Pub/Sub payload.
func MarshalShardedGuildEventFiltered(guildID string, rawEnv []byte, allowedUserIDs []string) ([]byte, error) {
	return json.Marshal(ShardedGuildEvent{
		GuildID:              strings.TrimSpace(guildID),
		HasAllowedUserFilter: true,
		AllowedUserIDs:       cleanRoutingSessionIDs(allowedUserIDs),
		Envelope:             json.RawMessage(rawEnv),
	})
}

// ParseShardedGuildEventFull decodes a sharded guild Pub/Sub payload including optional allowed-user filtering.
func ParseShardedGuildEventFull(raw []byte) (ShardedGuildEvent, bool) {
	var msg ShardedGuildEvent
	if err := json.Unmarshal(raw, &msg); err != nil {
		return ShardedGuildEvent{}, false
	}
	msg.GuildID = strings.TrimSpace(msg.GuildID)
	if msg.GuildID == "" || len(msg.Envelope) == 0 {
		return ShardedGuildEvent{}, false
	}
	msg.AllowedUserIDs = cleanRoutingSessionIDs(msg.AllowedUserIDs)
	return msg, true
}

// ParseShardedGuildEvent decodes a sharded guild Pub/Sub payload into (guildID, rawEnvelope, ok).
func ParseShardedGuildEvent(raw []byte) (string, []byte, bool) {
	msg, ok := ParseShardedGuildEventFull(raw)
	if !ok {
		return "", nil, false
	}
	return msg.GuildID, []byte(msg.Envelope), true
}

// ShardedUserEvent wraps an Envelope with its target userID and optional session routing filters
// for sharded Pub/Sub transport.
type ShardedUserEvent struct {
	UserID            string          `json:"userID"`
	TargetSessionIDs  []string        `json:"targetSessionIDs,omitempty"`
	ExcludeSessionIDs []string        `json:"excludeSessionIDs,omitempty"`
	Envelope          json.RawMessage `json:"envelope"`
}

func cleanRoutingSessionIDs(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		sid := strings.TrimSpace(raw)
		if sid == "" {
			continue
		}
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		out = append(out, sid)
	}
	return out
}

// MarshalShardedUserEvent serializes a userID and encoded envelope into a sharded Pub/Sub payload.
func MarshalShardedUserEvent(userID string, rawEnv []byte) ([]byte, error) {
	return MarshalTargetedShardedUserEvent(userID, nil, nil, rawEnv)
}

// MarshalTargetedShardedUserEvent serializes a userID, optional session filters, and encoded envelope
// into a sharded Pub/Sub payload.
func MarshalTargetedShardedUserEvent(userID string, targetSessionIDs, excludeSessionIDs []string, rawEnv []byte) ([]byte, error) {
	return json.Marshal(ShardedUserEvent{
		UserID:            userID,
		TargetSessionIDs:  cleanRoutingSessionIDs(targetSessionIDs),
		ExcludeSessionIDs: cleanRoutingSessionIDs(excludeSessionIDs),
		Envelope:          json.RawMessage(rawEnv),
	})
}

// ParseShardedUserEventFull decodes a sharded Pub/Sub payload including optional session routing filters.
func ParseShardedUserEventFull(raw []byte) (ShardedUserEvent, bool) {
	var msg ShardedUserEvent
	if err := json.Unmarshal(raw, &msg); err != nil {
		return ShardedUserEvent{}, false
	}
	msg.UserID = strings.TrimSpace(msg.UserID)
	if msg.UserID == "" || len(msg.Envelope) == 0 {
		return ShardedUserEvent{}, false
	}
	msg.TargetSessionIDs = cleanRoutingSessionIDs(msg.TargetSessionIDs)
	msg.ExcludeSessionIDs = cleanRoutingSessionIDs(msg.ExcludeSessionIDs)
	return msg, true
}

// ParseShardedUserEvent decodes a sharded Pub/Sub payload into (userID, rawEnvelope, ok).
func ParseShardedUserEvent(raw []byte) (string, []byte, bool) {
	msg, ok := ParseShardedUserEventFull(raw)
	if !ok {
		return "", nil, false
	}
	return msg.UserID, []byte(msg.Envelope), true
}

const durableEnvelopeLua = `if ARGV[4] ~= "" then
	env = '{"type":' .. ARGV[2] .. ',"seq":' .. seq .. ',"timestampMs":' .. ARGV[3] .. ',"payload":' .. ARGV[4] .. '}'
else
	env = '{"type":' .. ARGV[2] .. ',"seq":' .. seq .. ',"timestampMs":' .. ARGV[3] .. '}'
end
`

const publishEnvelopeLua = `local sharded = '{"userID":' .. ARGV[6] .. ',"envelope":' .. env .. '}'
redis.call("PUBLISH", ARGV[7], sharded)
`

const publishDurableEventBody = `
local seq = redis.call("INCR", KEYS[1])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
local env
` + durableEnvelopeLua + `redis.call("ZADD", KEYS[2], seq, env)
redis.call("ZREMRANGEBYRANK", KEYS[2], 0, tonumber(ARGV[5]))
redis.call("EXPIRE", KEYS[2], tonumber(ARGV[1]))
` + publishEnvelopeLua

var luaPublishDurableEvent = goredis.NewScript(publishDurableEventBody + "return seq\n")

// Scripts serialize callers but don't roll back runtime errors. The marker is
// initially "0". A reservation records an attempted insert, while "pending"
// confirms ZADD succeeded. Only publication makes it a positive sequence.
// The inbox retains the original payload. Never extend the initial expiry.
const publishDurableEventOnceLua = `
local previous = redis.call("GET", KEYS[3])
if previous and string.match(previous, "^[1-9]%d*$") then
	return previous
end
local inboxType = redis.call("TYPE", KEYS[2]).ok
if inboxType ~= "none" and inboxType ~= "zset" then
	return redis.error_reply("WRONGTYPE durable inbox must be a sorted set")
end
if redis.acl_check_cmd and not (
	redis.acl_check_cmd("PUBLISH", ARGV[7], "") and
	redis.acl_check_cmd("PEXPIRE", KEYS[1], "1") and
	redis.acl_check_cmd("PEXPIRE", KEYS[2], "1") and
	redis.acl_check_cmd("ZRANGEBYSCORE", KEYS[2], "1", "1")
) then
	return redis.error_reply("NOPERM durable event delivery denied")
end
local seq, env
local outsideWindow = false
if previous and previous ~= "0" then
	local state, saved, fingerprint = string.match(previous, "^(%a+):(%d+):(%x+)$")
	seq = tonumber(saved)
	local latest = tonumber(redis.call("GET", KEYS[1]) or "0")
	if (state ~= "reserved" and state ~= "pending") or not seq or seq <= 0 or not latest or latest < seq then
		return redis.error_reply("ERR invalid pending durable sequence")
	end
	local rows = redis.call("ZRANGEBYSCORE", KEYS[2], seq, seq)
	env = rows[1]
	if #rows > 1 or (env and redis.sha1hex(env) ~= fingerprint) then
		return redis.error_reply("ERR pending durable event does not match inbox")
	end
	if not env then
		-- ListSince can already have returned the counter as its cursor.
		-- Only a confirmed insertion and a full newer window prove eviction.
		local limit = -tonumber(ARGV[5]) - 1
		outsideWindow = state == "pending" and latest - seq >= limit and
			redis.call("ZCOUNT", KEYS[2], "(" .. seq, "+inf") >= limit
		if not outsideWindow then
			seq = nil
		end
	elseif state == "reserved" then
		-- ZADD succeeded but its following marker write failed.
		previous = "pending:" .. saved .. ":" .. fingerprint
	end
end
if not previous then
	redis.call("SET", KEYS[3], "0", "EX", ARGV[1])
else
	redis.call("SET", KEYS[3], previous, "KEEPTTL")
end
local ttl = redis.call("PTTL", KEYS[3])
if ttl <= 0 then
	return redis.error_reply("ERR invalid durable marker expiry")
end
local function retain(key)
	if redis.call("PTTL", key) < ttl then
		redis.call("PEXPIRE", key, ttl)
	end
end
if not seq then
	seq = redis.call("INCR", KEYS[1])
end
retain(KEYS[1])
if not env then
` + durableEnvelopeLua + `
	if not outsideWindow then
		local identity = seq .. ":" .. redis.sha1hex(env)
		redis.call("SET", KEYS[3], "reserved:" .. identity, "KEEPTTL")
		redis.call("ZADD", KEYS[2], seq, env)
		redis.call("SET", KEYS[3], "pending:" .. identity, "KEEPTTL")
	end
end
retain(KEYS[2])
redis.call("ZREMRANGEBYRANK", KEYS[2], 0, tonumber(ARGV[5]))
` + publishEnvelopeLua + `
redis.call("SET", KEYS[3], seq, "KEEPTTL")
return seq
`

var luaPublishDurableEventOnce = goredis.NewScript(publishDurableEventOnceLua)

// PresencePubSubChannel returns the global Redis Pub/Sub channel for presence transitions.
func PresencePubSubChannel() string {
	return "om:pubsub:presence"
}

// OrgBroadcastPubSubChannel returns the global Redis Pub/Sub channel for org tree broadcasts.
func OrgBroadcastPubSubChannel() string {
	return "om:pubsub:org"
}

func (h *Hub) userEventKey(kind, userID string) string {
	if _, clustered := h.rdb.(*goredis.ClusterClient); clustered {
		return "om:evt:{" + hex.EncodeToString([]byte(userID)) + "}:" + kind
	}
	return "om:evt:" + kind + ":" + userID
}

// Hub publishes durable and ephemeral user events, presence updates, and org broadcasts over Redis.
type Hub struct {
	rdb             goredis.UniversalClient
	idleBypassUntil atomic.Int64
}

// NewHub constructs an event Hub backed by rdb, returning nil when rdb is nil.
func NewHub(rdb goredis.UniversalClient) *Hub {
	if rdb == nil {
		return nil
	}
	return &Hub{rdb: rdb}
}

// PublishDurableEvent allocates a per-user monotonic seq, stores the envelope
// in a bounded 500-item ZSet window, and pushes it over Redis Pub/Sub atomically.
func (h *Hub) PublishDurableEvent(ctx context.Context, userID, eventType string, payload any) (int64, error) {
	if h == nil || h.rdb == nil || userID == "" {
		return 0, nil
	}
	return h.publishDurableEvent(ctx, userID, eventType, "", payload)
}

// PublishDurableEventOnce returns the first sequence for a recipient, event type
// and stable event ID for InboxTTL. Confirmed retries never republish or extend the TTL.
// Callers must keep delivery pending unless a positive sequence is confirmed.
func (h *Hub) PublishDurableEventOnce(ctx context.Context, userID, eventType, eventID string, payload any) (int64, error) {
	if h == nil || h.rdb == nil || ctx == nil {
		return 0, fmt.Errorf("durable event publisher unavailable")
	}
	if strings.TrimSpace(userID) == "" || strings.TrimSpace(eventType) == "" || strings.TrimSpace(eventID) == "" {
		return 0, fmt.Errorf("durable event identity required")
	}
	seq, err := h.publishDurableEvent(ctx, userID, eventType, eventID, payload)
	if err != nil {
		return 0, err
	}
	if seq <= 0 {
		return 0, fmt.Errorf("durable event sequence not confirmed")
	}
	return seq, nil
}

func (h *Hub) durableEventOnceKey(userID, eventType, eventID string) string {
	kind := "once:" + hex.EncodeToString([]byte(eventType)) + ":" + hex.EncodeToString([]byte(eventID))
	return h.userEventKey(kind, userID)
}

func (h *Hub) publishDurableEvent(ctx context.Context, userID, eventType, eventID string, payload any) (int64, error) {
	var rawPayload []byte
	var err error
	if payload != nil {
		rawPayload, err = json.Marshal(payload)
		if err != nil {
			return 0, err
		}
	}
	typeJSON, err := json.Marshal(eventType)
	if err != nil {
		return 0, err
	}
	userIDJSON, err := json.Marshal(userID)
	if err != nil {
		return 0, err
	}
	channel := UserShardPubSubChannel(UserShardIndex(userID))
	script := luaPublishDurableEvent
	keys := []string{h.userEventKey("seq", userID), h.userEventKey("inbox", userID)}
	if eventID != "" {
		script = luaPublishDurableEventOnce
		keys = append(keys, h.durableEventOnceKey(userID, eventType, eventID))
	}
	seq, err := script.Run(
		ctx,
		h.rdb,
		keys,
		int64(InboxTTL.Seconds()),
		string(typeJSON),
		time.Now().UnixMilli(),
		string(rawPayload),
		-MaxInboxEvents-1,
		string(userIDJSON),
		channel,
	).Int64()
	return seq, err
}

// PublishEphemeralEvent delivers real-time signals (e.g., call signaling,
// session.kicked) without polluting the durable sync inbox.
func (h *Hub) PublishEphemeralEvent(ctx context.Context, userID, eventType string, payload any) error {
	return h.publishEphemeralEventRouted(ctx, userID, nil, nil, eventType, payload)
}

// PublishEphemeralEventToSessions delivers an ephemeral real-time event exclusively to the specified
// non-empty session IDs of userID. An empty cleaned target list fails closed instead of broadcasting.
func (h *Hub) PublishEphemeralEventToSessions(ctx context.Context, userID string, targetSessionIDs []string, eventType string, payload any) error {
	targets := cleanRoutingSessionIDs(targetSessionIDs)
	if len(targets) == 0 {
		return invalidSession
	}
	return h.publishEphemeralEventRouted(ctx, userID, targets, nil, eventType, payload)
}

// PublishEphemeralEventExcludingSessions delivers an ephemeral real-time event to all sessions of userID
// except those in excludeSessionIDs.
func (h *Hub) PublishEphemeralEventExcludingSessions(ctx context.Context, userID string, excludeSessionIDs []string, eventType string, payload any) error {
	return h.publishEphemeralEventRouted(ctx, userID, nil, cleanRoutingSessionIDs(excludeSessionIDs), eventType, payload)
}

func (h *Hub) publishEphemeralEventRouted(ctx context.Context, userID string, targetSessionIDs, excludeSessionIDs []string, eventType string, payload any) error {
	if h == nil || h.rdb == nil || userID == "" {
		return nil
	}
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	env := Envelope{
		Type:        eventType,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     rawPayload,
	}
	rawEnv, err := marshalEvent(env)
	if err != nil {
		return err
	}
	sharded, err := MarshalTargetedShardedUserEvent(userID, targetSessionIDs, excludeSessionIDs, rawEnv)
	if err != nil {
		return err
	}
	return h.rdb.Publish(ctx, UserShardPubSubChannel(UserShardIndex(userID)), sharded).Err()
}

// SessionKickedPayload describes the routing and reason for a session.kicked event.
type SessionKickedPayload struct {
	Reason           string   `json:"reason"`
	KeepSessionID    string   `json:"keepSessionID,omitempty"`
	TargetSessionIDs []string `json:"targetSessionIDs,omitempty"`
}

// PublishSessionKickedTargets emits a versioned session.kicked event scoped by keepSessionID or targetSessionIDs.
func (h *Hub) PublishSessionKickedTargets(ctx context.Context, userID, reason, keepSessionID string, targetSessionIDs []string) error {
	// A non-nil empty list must not become an omitted target (broadcast).
	if targetSessionIDs != nil && len(targetSessionIDs) == 0 {
		return invalidSession
	}
	return h.PublishEphemeralEvent(ctx, userID, TypeSessionKicked, SessionKickedPayload{
		Reason:           reason,
		KeepSessionID:    keepSessionID,
		TargetSessionIDs: targetSessionIDs,
	})
}

// PublishSessionDevicesChanged emits a versioned session.devices_changed event for userID.
func (h *Hub) PublishSessionDevicesChanged(ctx context.Context, userID string, payload any) error {
	return h.PublishEphemeralEvent(ctx, userID, TypeSessionDevicesChanged, payload)
}

// PublishOrgTreeUpdated broadcasts an organization tree version update to all gateways.
func (h *Hub) PublishOrgTreeUpdated(ctx context.Context, version int64) error {
	if h == nil || h.rdb == nil {
		return nil
	}
	rawPayload, err := json.Marshal(map[string]any{"treeVersion": version})
	if err != nil {
		return err
	}
	env := Envelope{
		Type:        TypeOrgTreeUpdated,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     rawPayload,
	}
	rawEnv, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return h.rdb.Publish(ctx, OrgBroadcastPubSubChannel(), rawEnv).Err()
}

// PublishGuildEvent broadcasts a real-time ephemeral guild event (voice state or channel message)
// over `om:pubsub:guild:shard:<0..15>` without storing it in per-user 500-item durable ZSets.
func (h *Hub) PublishGuildEvent(ctx context.Context, guildID, eventType string, payload any) error {
	guildID = strings.TrimSpace(guildID)
	if h == nil || h.rdb == nil || guildID == "" || eventType == "" {
		return nil
	}
	var rawPayload []byte
	var err error
	if payload != nil {
		rawPayload, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}
	env := Envelope{
		Type:        eventType,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     rawPayload,
	}
	rawEnv, err := marshalEvent(env)
	if err != nil {
		return err
	}
	sharded, err := MarshalShardedGuildEvent(guildID, rawEnv)
	if err != nil {
		return err
	}
	return h.rdb.Publish(ctx, GuildShardPubSubChannel(GuildShardIndex(guildID)), sharded).Err()
}

// PublishGuildEventFiltered broadcasts a real-time ephemeral guild event over `om:pubsub:guild:shard:<0..15>`
// restricted strictly to connections whose userID is in allowedUserIDs (fail-closed when empty).
func (h *Hub) PublishGuildEventFiltered(ctx context.Context, guildID, eventType string, payload any, allowedUserIDs []string) error {
	guildID = strings.TrimSpace(guildID)
	if h == nil || h.rdb == nil || guildID == "" || eventType == "" {
		return nil
	}
	var rawPayload []byte
	var err error
	if payload != nil {
		rawPayload, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}
	env := Envelope{
		Type:        eventType,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     rawPayload,
	}
	rawEnv, err := marshalEvent(env)
	if err != nil {
		return err
	}
	sharded, err := MarshalShardedGuildEventFiltered(guildID, rawEnv, allowedUserIDs)
	if err != nil {
		return err
	}
	return h.rdb.Publish(ctx, GuildShardPubSubChannel(GuildShardIndex(guildID)), sharded).Err()
}

var luaListEventsSince = goredis.NewScript(`
local seqStr = redis.call("GET", KEYS[1])
local latestSeq = 0
if seqStr then
	latestSeq = tonumber(seqStr) or 0
end
local sinceSeq = tonumber(ARGV[1]) or 0
if sinceSeq <= 0 then
	return {latestSeq, 1, {}}
end
if latestSeq == 0 or sinceSeq > latestSeq then
	return {latestSeq, 1, {}}
end
if sinceSeq == latestSeq then
	return {latestSeq, 0, {}}
end
local oldest = redis.call("ZRANGE", KEYS[2], 0, 0, "WITHSCORES")
if #oldest < 2 then
	return {latestSeq, 1, {}}
end
local oldestScore = tonumber(oldest[2]) or 0
if oldestScore > sinceSeq + 1 then
	return {latestSeq, 1, {}}
end
local members = redis.call("ZRANGEBYSCORE", KEYS[2], "(" .. tostring(sinceSeq), tostring(latestSeq))
return {latestSeq, 0, members}
`)

func parseLuaInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case string:
		p, err := strconv.ParseInt(n, 10, 64)
		return p, err == nil
	default:
		return 0, false
	}
}

// ListSince returns missed durable events with seq > sinceSeq.
// If sinceSeq == 0, the server sequence expired/rewound (latestSeq == 0 or sinceSeq > latestSeq),
// or sinceSeq falls behind the retained ZSet window, syncResetRequired is true.
func (h *Hub) ListSince(ctx context.Context, userID string, sinceSeq int64) (events []Envelope, latestSeq int64, syncResetRequired bool, err error) {
	if h == nil || h.rdb == nil || userID == "" {
		return nil, 0, sinceSeq <= 0, nil
	}
	seqKey := h.userEventKey("seq", userID)
	inbox := h.userEventKey("inbox", userID)
	if res, lErr := luaListEventsSince.Run(ctx, h.rdb, []string{seqKey, inbox}, sinceSeq).Result(); lErr != nil {
		return nil, 0, false, lErr
	} else if arr, ok := res.([]any); ok && len(arr) == 3 {
		latestSeq, _ = parseLuaInt64(arr[0])
		resetFlag, _ := parseLuaInt64(arr[1])
		if resetFlag != 0 {
			return nil, latestSeq, true, nil
		}
		rawMembers, _ := arr[2].([]any)
		events = make([]Envelope, 0, len(rawMembers))
		for _, item := range rawMembers {
			var rawStr string
			switch v := item.(type) {
			case string:
				rawStr = v
			case []byte:
				rawStr = string(v)
			default:
				continue
			}
			var env Envelope
			if uErr := json.Unmarshal([]byte(rawStr), &env); uErr == nil && (env.Seq <= 0 || env.Seq <= latestSeq) {
				events = append(events, env)
			}
		}
		return events, latestSeq, false, nil
	}

	seqStr, err := h.rdb.Get(ctx, seqKey).Result()
	if err != nil && err != goredis.Nil {
		return nil, 0, false, err
	}
	if seqStr != "" {
		latestSeq, _ = strconv.ParseInt(seqStr, 10, 64)
	}
	if sinceSeq <= 0 {
		return nil, latestSeq, true, nil
	}
	if latestSeq == 0 || sinceSeq > latestSeq {
		return nil, latestSeq, true, nil
	}
	if sinceSeq == latestSeq {
		return []Envelope{}, latestSeq, false, nil
	}
	oldest, err := h.rdb.ZRangeWithScores(ctx, inbox, 0, 0).Result()
	if err != nil {
		return nil, latestSeq, false, err
	}
	if len(oldest) == 0 || int64(oldest[0].Score) > sinceSeq+1 {
		return nil, latestSeq, true, nil
	}
	members, err := h.rdb.ZRangeByScore(ctx, inbox, &goredis.ZRangeBy{
		Min: fmt.Sprintf("(%d", sinceSeq),
		Max: strconv.FormatInt(latestSeq, 10),
	}).Result()
	if err != nil {
		return nil, latestSeq, false, err
	}
	events = make([]Envelope, 0, len(members))
	for _, m := range members {
		var env Envelope
		if uErr := json.Unmarshal([]byte(m), &env); uErr == nil && (env.Seq <= 0 || env.Seq <= latestSeq) {
			events = append(events, env)
		}
	}
	return events, latestSeq, false, nil
}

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
	MaxInboxEvents         = 500
	InboxTTL               = 7 * 24 * time.Hour
	UserPubSubShards       = 16
	UserShardChannelPrefix = "om:pubsub:user:shard:"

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

var luaPublishDurableEvent = goredis.NewScript(`
local seq = redis.call("INCR", KEYS[1])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
local env
if ARGV[4] ~= "" then
	env = '{"type":' .. ARGV[2] .. ',"seq":' .. seq .. ',"timestampMs":' .. ARGV[3] .. ',"payload":' .. ARGV[4] .. '}'
else
	env = '{"type":' .. ARGV[2] .. ',"seq":' .. seq .. ',"timestampMs":' .. ARGV[3] .. '}'
end
redis.call("ZADD", KEYS[2], seq, env)
redis.call("ZREMRANGEBYRANK", KEYS[2], 0, tonumber(ARGV[5]))
redis.call("EXPIRE", KEYS[2], tonumber(ARGV[1]))
local sharded = '{"userID":' .. ARGV[6] .. ',"envelope":' .. env .. '}'
redis.call("PUBLISH", ARGV[7], sharded)
return seq
`)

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
	seq, err := luaPublishDurableEvent.Run(
		ctx,
		h.rdb,
		[]string{h.userEventKey("seq", userID), h.userEventKey("inbox", userID)},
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

// ListSince returns missed durable events with seq > sinceSeq.
// If sinceSeq == 0, the server sequence expired/rewound (latestSeq == 0 or sinceSeq > latestSeq),
// or sinceSeq falls behind the retained ZSet window, syncResetRequired is true.
func (h *Hub) ListSince(ctx context.Context, userID string, sinceSeq int64) (events []Envelope, latestSeq int64, syncResetRequired bool, err error) {
	if h == nil || h.rdb == nil || userID == "" {
		return nil, 0, sinceSeq <= 0, nil
	}
	seqStr, err := h.rdb.Get(ctx, h.userEventKey("seq", userID)).Result()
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
	inbox := h.userEventKey("inbox", userID)
	oldest, err := h.rdb.ZRangeWithScores(ctx, inbox, 0, 0).Result()
	if err != nil {
		return nil, latestSeq, false, err
	}
	if len(oldest) == 0 || int64(oldest[0].Score) > sinceSeq+1 {
		return nil, latestSeq, true, nil
	}
	members, err := h.rdb.ZRangeByScore(ctx, inbox, &goredis.ZRangeBy{
		Min: fmt.Sprintf("(%d", sinceSeq),
		Max: "+inf",
	}).Result()
	if err != nil {
		return nil, latestSeq, false, err
	}
	events = make([]Envelope, 0, len(members))
	for _, m := range members {
		var env Envelope
		if uErr := json.Unmarshal([]byte(m), &env); uErr == nil {
			events = append(events, env)
		}
	}
	return events, latestSeq, false, nil
}

// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package livekit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/livekit/protocol/auth"
	lkproto "github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go"
	"github.com/twitchtv/twirp"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

const (
	defaultJoinTokenTTL    = 6 * time.Hour
	defaultEmptyTimeoutSec = 300
	systemDataTopic        = "system"
)

var (
	_ MeetingRTC         = (*Client)(nil)
	_ RevocableAdmission = (*Client)(nil)
	_ http.Handler       = (*Client)(nil)
)

// Client implements MeetingRTC, RevocableAdmission, and optional HTTP signaling
// admission proxying backed by LiveKit Server's RoomService Twirp API.
type Client struct {
	cfg        config.LiveKitConfig
	urls       []string
	hostURL    string
	roomClient *lksdk.RoomServiceClient
	logger     *zap.Logger
	admission  *signalAdmission
	urlIdx     atomic.Uint64
}

// NewClient constructs a LiveKit Client using cfg.InnerURL (falling back to the first
// configured URL) converted from ws/wss to http/https for Twirp RoomService calls.
func NewClient(cfg config.LiveKitConfig, log *zap.Logger) *Client {
	if log == nil {
		log = zap.NewNop()
	}

	urls := make([]string, 0, len(cfg.URL))
	for _, raw := range cfg.URL {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			urls = append(urls, trimmed)
		}
	}

	cfgCopy := cfg
	cfgCopy.URL = urls
	if cfg.SignalVersions != nil {
		cfgCopy.SignalVersions = append([]string(nil), cfg.SignalVersions...)
	}

	rawHost := strings.TrimSpace(cfg.InnerURL)
	if rawHost == "" && len(urls) > 0 {
		rawHost = urls[0]
	}
	hostURL := toHTTPURL(rawHost)

	return &Client{
		cfg:        cfgCopy,
		urls:       urls,
		hostURL:    hostURL,
		roomClient: lksdk.NewRoomServiceClient(hostURL, cfgCopy.APIKey, cfgCopy.APISecret),
		logger:     log,
	}
}

// JoinURL returns the next configured client signaling URL in round-robin order.
func (c *Client) JoinURL() string {
	if c == nil || len(c.urls) == 0 {
		return ""
	}
	if len(c.urls) == 1 {
		return c.urls[0]
	}
	idx := (c.urlIdx.Add(1) - 1) % uint64(len(c.urls))
	return c.urls[idx]
}

// WebhookCredentials returns the configured LiveKit API key and secret used to
// authenticate incoming webhook requests.
func (c *Client) WebhookCredentials() (apiKey, apiSecret string) {
	if c == nil {
		return "", ""
	}
	return c.cfg.APIKey, c.cfg.APISecret
}

// IsNotFound reports whether err represents a missing LiveKit room, participant, or track.
func (c *Client) IsNotFound(err error) bool {
	return isNotFoundError(err)
}

// GetJoinToken issues a signed LiveKit participant JWT and returns (token, liveURL, err).
func (c *Client) GetJoinToken(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, isListener bool) (string, string, error) {
	if isListener {
		return c.getJoinToken(ctx, roomID, identity, metadata, MediaPublishGrant{
			Restricted:     true,
			CanPublish:     false,
			CanPublishData: false,
		}, nil)
	}
	return c.getJoinToken(ctx, roomID, identity, metadata, MediaPublishGrant{
		Restricted:     false,
		CanPublish:     true,
		CanPublishData: true,
	}, nil)
}

// GetJoinTokenWithGrant issues a signed LiveKit participant JWT with explicit SFU media source permissions.
func (c *Client) GetJoinTokenWithGrant(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, grant MediaPublishGrant) (string, string, error) {
	return c.getJoinToken(ctx, roomID, identity, metadata, grant, nil)
}

func buildParticipantVideoGrant(roomID string, mediaGrant MediaPublishGrant) *auth.VideoGrant {
	grant := &auth.VideoGrant{
		RoomJoin: true,
		Room:     roomID,
	}
	grant.SetCanSubscribe(true)
	grant.SetCanUpdateOwnMetadata(false)
	canPublish, canPublishData, sources := EffectiveMediaGrant(mediaGrant)
	grant.SetCanPublish(canPublish)
	grant.SetCanPublishData(canPublishData)
	if canPublish && len(sources) > 0 {
		grant.SetCanPublishSources(sources)
	}
	return grant
}

func (c *Client) getJoinToken(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, mediaGrant MediaPublishGrant, invitedVersion *string) (string, string, error) {
	if c == nil || strings.TrimSpace(c.cfg.APIKey) == "" || strings.TrimSpace(c.cfg.APISecret) == "" {
		return "", "", errs.ErrInternalServer.WrapMsg("livekit credentials are not configured")
	}
	if strings.TrimSpace(roomID) == "" {
		return "", "", errs.ErrArgs.WrapMsg("roomID is required")
	}
	if strings.TrimSpace(identity) == "" {
		return "", "", errs.ErrArgs.WrapMsg("identity is required")
	}

	ttl := time.Duration(c.cfg.JoinTokenExpireSeconds) * time.Second
	if ttl <= 0 {
		ttl = defaultJoinTokenTTL
	}
	now := time.Now().UTC()
	expiresAt := now.Add(ttl)

	grant := buildParticipantVideoGrant(roomID, mediaGrant)

	var name string
	var metaJSON string
	if metadata != nil {
		if metadata.UserInfo != nil {
			name = strings.TrimSpace(metadata.UserInfo.Nickname)
		}
		raw, err := json.Marshal(metadata)
		if err != nil {
			return "", "", errs.WrapMsg(err, "marshal participant metadata")
		}
		metaJSON = string(raw)
	}

	generation, err := c.admissionGeneration(ctx, roomID, identity, invitedVersion, false)
	if err != nil {
		return "", "", err
	}
	var attrs map[string]string
	if generation != "" {
		attrs = map[string]string{admissionAttribute: generation}
	}

	claims := signalClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    c.cfg.APIKey,
			Subject:   identity,
			NotBefore: jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(expiresAt),
		},
		Video:      grant,
		Name:       name,
		Metadata:   metaJSON,
		Attributes: attrs,
	}

	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString([]byte(c.cfg.APISecret))
	if err != nil {
		return "", "", errs.WrapMsg(err, "sign livekit join jwt")
	}

	logger.FromContext(ctx, c.logger).Debug("issued livekit join token",
		zap.String("roomID", roomID),
		zap.String("identity", identity),
		zap.Bool("canPublish", grant.GetCanPublish()),
		zap.Strings("canPublishSources", grant.CanPublishSources),
	)
	return signed, c.JoinURL(), nil
}

// CreateRoom provisions a LiveKit room with roomMeta and issues a join token for identity.
func (c *Client) CreateRoom(ctx context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, participantMeta *dto.ParticipantMetaData) (string, string, string, error) {
	return c.CreateRoomWithGrant(ctx, roomID, identity, roomMeta, participantMeta, MediaPublishGrant{
		Restricted:     false,
		CanPublish:     true,
		CanPublishData: true,
	})
}

// CreateRoomWithGrant provisions a LiveKit room with roomMeta and issues a grant-scoped join token for identity.
func (c *Client) CreateRoomWithGrant(ctx context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, participantMeta *dto.ParticipantMetaData, grant MediaPublishGrant) (string, string, string, error) {
	if err := c.ensureRoomClient(); err != nil {
		return "", "", "", err
	}
	if strings.TrimSpace(roomID) == "" {
		return "", "", "", errs.ErrArgs.WrapMsg("roomID is required")
	}
	if strings.TrimSpace(identity) == "" {
		return "", "", "", errs.ErrArgs.WrapMsg("identity is required")
	}

	var metaJSON string
	if roomMeta != nil {
		raw, err := json.Marshal(roomMeta)
		if err != nil {
			return "", "", "", errs.WrapMsg(err, "marshal room metadata")
		}
		metaJSON = string(raw)
	}

	emptyTimeout := c.cfg.EmptyTimeoutSeconds
	if emptyTimeout == 0 {
		emptyTimeout = defaultEmptyTimeoutSec
	}

	room, err := c.roomClient.CreateRoom(ctx, &lkproto.CreateRoomRequest{
		Name:         roomID,
		EmptyTimeout: emptyTimeout,
		Metadata:     metaJSON,
	})
	if err != nil {
		return "", "", "", c.mapRPCError(err, "create livekit room")
	}

	token, liveURL, err := c.GetJoinTokenWithGrant(ctx, roomID, identity, participantMeta, grant)
	if err != nil {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = c.CloseRoom(closeCtx, roomID)
		cancel()
		return "", "", "", err
	}
	return room.GetSid(), token, liveURL, nil
}

// GetRoomData fetches the live room and decodes its JSON MeetingMetadata.
func (c *Client) GetRoomData(ctx context.Context, roomID string) (*dto.MeetingMetadata, error) {
	room, err := c.GetRoom(ctx, roomID)
	if err != nil {
		return nil, err
	}
	raw := strings.TrimSpace(room.GetMetadata())
	if raw == "" {
		return &dto.MeetingMetadata{}, nil
	}
	var meta dto.MeetingMetadata
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return nil, errs.WrapMsg(err, "unmarshal livekit room metadata")
	}
	return &meta, nil
}

// GetAllRooms returns all active LiveKit rooms.
func (c *Client) GetAllRooms(ctx context.Context) ([]*lkproto.Room, error) {
	if err := c.ensureRoomClient(); err != nil {
		return nil, err
	}
	resp, err := c.roomClient.ListRooms(ctx, &lkproto.ListRoomsRequest{})
	if err != nil {
		return nil, c.mapRPCError(err, "list livekit rooms")
	}
	return resp.GetRooms(), nil
}

// GetRoom fetches a single active LiveKit room by roomID, returning ErrRecordNotFound if absent.
func (c *Client) GetRoom(ctx context.Context, roomID string) (*lkproto.Room, error) {
	if err := c.ensureRoomClient(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(roomID) == "" {
		return nil, errs.ErrArgs.WrapMsg("roomID is required")
	}
	resp, err := c.roomClient.ListRooms(ctx, &lkproto.ListRoomsRequest{Names: []string{roomID}})
	if err != nil {
		return nil, c.mapRPCError(err, "get livekit room")
	}
	for _, room := range resp.GetRooms() {
		if room != nil && room.GetName() == roomID {
			return room, nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("room does not exist", "roomID", roomID)
}

// RoomExists verifies that roomID is active on LiveKit and returns its SID.
func (c *Client) RoomExists(ctx context.Context, roomID string) (string, error) {
	room, err := c.GetRoom(ctx, roomID)
	if err != nil {
		return "", err
	}
	return room.GetSid(), nil
}

// UpdateMetadata serializes info and updates the LiveKit room's metadata.
func (c *Client) UpdateMetadata(ctx context.Context, info *dto.MeetingMetadata) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	var roomID string
	if info != nil && info.Detail != nil && info.Detail.Info != nil && info.Detail.Info.SystemGenerated != nil {
		roomID = strings.TrimSpace(info.Detail.Info.SystemGenerated.MeetingID)
	}
	if roomID == "" {
		return errs.ErrArgs.WrapMsg("meetingID is required in room metadata")
	}
	raw, err := json.Marshal(info)
	if err != nil {
		return errs.WrapMsg(err, "marshal room metadata")
	}
	if _, err := c.roomClient.UpdateRoomMetadata(ctx, &lkproto.UpdateRoomMetadataRequest{
		Room:     roomID,
		Metadata: string(raw),
	}); err != nil {
		return c.mapRPCError(err, "update room metadata")
	}
	return nil
}

// CloseRoom deletes an active room from LiveKit.
func (c *Client) CloseRoom(ctx context.Context, roomID string) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" {
		return errs.ErrArgs.WrapMsg("roomID is required")
	}
	if _, err := c.roomClient.DeleteRoom(ctx, &lkproto.DeleteRoomRequest{Room: roomID}); err != nil {
		return c.mapRPCError(err, "delete livekit room")
	}
	return nil
}

// RemoveParticipant disconnects userID from roomID.
func (c *Client) RemoveParticipant(ctx context.Context, roomID, userID string) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" {
		return errs.ErrArgs.WrapMsg("roomID is required")
	}
	if strings.TrimSpace(userID) == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}
	if _, err := c.roomClient.RemoveParticipant(ctx, &lkproto.RoomParticipantIdentity{
		Room:     roomID,
		Identity: userID,
	}); err != nil {
		return c.mapRPCError(err, "remove livekit participant")
	}
	return nil
}

// ToggleMediaStream mutes or unmutes a participant's audio or video published track.
func (c *Client) ToggleMediaStream(ctx context.Context, roomID, userID, mediaType string, mute bool) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" {
		return errs.ErrArgs.WrapMsg("roomID is required")
	}
	if strings.TrimSpace(userID) == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}

	var targetType lkproto.TrackType
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case AudioTrack:
		targetType = lkproto.TrackType_AUDIO
	case VideoTrack:
		targetType = lkproto.TrackType_VIDEO
	default:
		return errs.ErrArgs.WrapMsg("unsupported media type", "mediaType", mediaType)
	}

	participant, err := c.roomClient.GetParticipant(ctx, &lkproto.RoomParticipantIdentity{
		Room:     roomID,
		Identity: userID,
	})
	if err != nil {
		return c.mapRPCError(err, "get participant for media toggle")
	}

	matched := 0
	for _, track := range participant.GetTracks() {
		if !isTrackMatchedForMediaToggle(targetType, track) {
			continue
		}
		matched++
		if _, err := c.roomClient.MutePublishedTrack(ctx, &lkproto.MuteRoomTrackRequest{
			Room:     roomID,
			Identity: userID,
			TrackSid: track.GetSid(),
			Muted:    mute,
		}); err != nil {
			return c.mapRPCError(err, "mute published track")
		}
	}
	if matched == 0 {
		return errs.ErrRecordNotFound.WrapMsg("track not found", "roomID", roomID, "userID", userID, "mediaType", mediaType)
	}
	return nil
}

func isTrackMatchedForMediaToggle(targetType lkproto.TrackType, track *lkproto.TrackInfo) bool {
	if track == nil || track.GetType() != targetType || track.GetSid() == "" {
		return false
	}
	switch targetType {
	case lkproto.TrackType_AUDIO:
		return track.GetSource() != lkproto.TrackSource_SCREEN_SHARE_AUDIO
	case lkproto.TrackType_VIDEO:
		return track.GetSource() != lkproto.TrackSource_SCREEN_SHARE
	default:
		return false
	}
}

// UpdateParticipantPermission dynamically synchronizes a connected participant's SFU publish permissions.
func (c *Client) UpdateParticipantPermission(ctx context.Context, roomID, userID string, grant MediaPublishGrant) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" {
		return errs.ErrArgs.WrapMsg("roomID is required")
	}
	if strings.TrimSpace(userID) == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}
	canPublish, canPublishData, sources := EffectiveMediaGrant(grant)
	perm := &lkproto.ParticipantPermission{
		CanSubscribe:      true,
		CanPublish:        canPublish,
		CanPublishData:    canPublishData,
		CanPublishSources: sources,
		CanUpdateMetadata: false,
	}
	if _, err := c.roomClient.UpdateParticipant(ctx, &lkproto.UpdateParticipantRequest{
		Room:       roomID,
		Identity:   userID,
		Permission: perm,
	}); err != nil {
		return c.mapRPCError(err, "update participant permission")
	}
	return nil
}

// MuteDisallowedParticipantTracks mutes any active published tracks belonging to revoked sources.
func (c *Client) MuteDisallowedParticipantTracks(ctx context.Context, roomID, userID string, allowedSources []lkproto.TrackSource) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" || strings.TrimSpace(userID) == "" {
		return errs.ErrArgs.WrapMsg("roomID and userID are required")
	}
	participant, err := c.roomClient.GetParticipant(ctx, &lkproto.RoomParticipantIdentity{
		Room:     roomID,
		Identity: userID,
	})
	if err != nil {
		mapped := c.mapRPCError(err, "get participant for permission track mute")
		if isNotFoundError(mapped) {
			return nil
		}
		return mapped
	}
	return c.MuteDisallowedTracks(ctx, roomID, userID, participant.GetTracks(), allowedSources)
}

// MuteDisallowedTracks mutes any active published tracks in tracks belonging to revoked sources
// without issuing a redundant GetParticipant RPC when track metadata is already available.
func (c *Client) MuteDisallowedTracks(ctx context.Context, roomID, userID string, tracks []*lkproto.TrackInfo, allowedSources []lkproto.TrackSource) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" || strings.TrimSpace(userID) == "" {
		return errs.ErrArgs.WrapMsg("roomID and userID are required")
	}
	allowed := make(map[lkproto.TrackSource]struct{}, len(allowedSources))
	for _, s := range NormalizeTrackSources(allowedSources) {
		allowed[s] = struct{}{}
	}
	for _, track := range tracks {
		if track == nil || track.GetSid() == "" || track.GetMuted() {
			continue
		}
		src := track.GetSource()
		if src == lkproto.TrackSource_UNKNOWN {
			switch track.GetType() {
			case lkproto.TrackType_AUDIO:
				src = lkproto.TrackSource_MICROPHONE
			case lkproto.TrackType_VIDEO:
				src = lkproto.TrackSource_CAMERA
			}
		}
		if _, ok := allowed[src]; ok {
			continue
		}
		if _, mErr := c.roomClient.MutePublishedTrack(ctx, &lkproto.MuteRoomTrackRequest{
			Room:     roomID,
			Identity: userID,
			TrackSid: track.GetSid(),
			Muted:    true,
		}); mErr != nil {
			mapped := c.mapRPCError(mErr, "mute disallowed published track")
			if isNotFoundError(mapped) {
				continue
			}
			return mapped
		}
	}
	return nil
}

// SendRoomData deterministically marshals notify and sends it as a reliable data
// packet on topic "system" to the room (or the targeted userIDs when non-empty).
func (c *Client) SendRoomData(ctx context.Context, roomID string, userIDs *[]string, notify *meetingnotify.NotifyMeetingData) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" {
		return errs.ErrArgs.WrapMsg("roomID is required")
	}
	if notify == nil {
		return errs.ErrArgs.WrapMsg("notify payload is required")
	}

	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(notify)
	if err != nil {
		return errs.WrapMsg(err, "marshal meeting notify payload")
	}

	topic := systemDataTopic
	req := &lkproto.SendDataRequest{
		Room:  roomID,
		Data:  payload,
		Kind:  lkproto.DataPacket_RELIABLE,
		Topic: &topic,
	}
	if userIDs != nil && len(*userIDs) > 0 {
		req.DestinationIdentities = append([]string(nil), (*userIDs)...)
	}

	if _, err := c.roomClient.SendData(ctx, req); err != nil {
		return c.mapRPCError(err, "send livekit room data")
	}
	return nil
}

// ListParticipants returns all participants currently in roomID.
func (c *Client) ListParticipants(ctx context.Context, roomID string) ([]*lkproto.ParticipantInfo, error) {
	if err := c.ensureRoomClient(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(roomID) == "" {
		return nil, errs.ErrArgs.WrapMsg("roomID is required")
	}
	resp, err := c.roomClient.ListParticipants(ctx, &lkproto.ListParticipantsRequest{Room: roomID})
	if err != nil {
		return nil, c.mapRPCError(err, "list livekit participants")
	}
	return resp.GetParticipants(), nil
}

// GetParticipantUserIDs returns the identity strings of all participants in roomID.
func (c *Client) GetParticipantUserIDs(ctx context.Context, roomID string) ([]string, error) {
	participants, err := c.ListParticipants(ctx, roomID)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(participants))
	for _, p := range participants {
		if p != nil && p.GetIdentity() != "" {
			ids = append(ids, p.GetIdentity())
		}
	}
	return ids, nil
}

// UpdateParticipantData updates a participant's JSON metadata (and nickname if present).
func (c *Client) UpdateParticipantData(ctx context.Context, data *dto.ParticipantMetaData, roomID, userID string) error {
	if err := c.ensureRoomClient(); err != nil {
		return err
	}
	if strings.TrimSpace(roomID) == "" {
		return errs.ErrArgs.WrapMsg("roomID is required")
	}
	if strings.TrimSpace(userID) == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}
	if data == nil {
		return errs.ErrArgs.WrapMsg("participant metadata is required")
	}

	raw, err := json.Marshal(data)
	if err != nil {
		return errs.WrapMsg(err, "marshal participant metadata")
	}

	var name string
	if data.UserInfo != nil {
		name = strings.TrimSpace(data.UserInfo.Nickname)
	}

	if _, err := c.roomClient.UpdateParticipant(ctx, &lkproto.UpdateParticipantRequest{
		Room:     roomID,
		Identity: userID,
		Metadata: string(raw),
		Name:     name,
	}); err != nil {
		return c.mapRPCError(err, "update participant metadata")
	}
	return nil
}

func (c *Client) getParticipant(ctx context.Context, roomID, userID string) (*lkproto.ParticipantInfo, error) {
	if err := c.ensureRoomClient(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(roomID) == "" {
		return nil, errs.ErrArgs.WrapMsg("roomID is required")
	}
	if strings.TrimSpace(userID) == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}

	participant, err := c.roomClient.GetParticipant(ctx, &lkproto.RoomParticipantIdentity{
		Room:     roomID,
		Identity: userID,
	})
	if err != nil {
		return nil, c.mapRPCError(err, "get participant")
	}
	return participant, nil
}

// GetParticipantSID identifies the current RTC connection without listing the entire room.
func (c *Client) GetParticipantSID(ctx context.Context, roomID, userID string) (string, error) {
	participant, err := c.getParticipant(ctx, roomID, userID)
	if err != nil {
		return "", err
	}
	return participant.GetSid(), nil
}

// GetParticipantMetaData retrieves and decodes a participant's JSON ParticipantMetaData.
func (c *Client) GetParticipantMetaData(ctx context.Context, roomID, userID string) (*dto.ParticipantMetaData, error) {
	participant, err := c.getParticipant(ctx, roomID, userID)
	if err != nil {
		return nil, err
	}
	raw := strings.TrimSpace(participant.GetMetadata())
	if raw == "" {
		return &dto.ParticipantMetaData{}, nil
	}
	var meta dto.ParticipantMetaData
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return nil, errs.WrapMsg(err, "unmarshal participant metadata")
	}
	return &meta, nil
}

func (c *Client) ensureRoomClient() error {
	if c == nil || c.roomClient == nil {
		return errs.ErrInternalServer.WrapMsg("livekit client is not initialized")
	}
	return nil
}

func (c *Client) mapRPCError(err error, op string) error {
	if err == nil {
		return nil
	}
	if isNotFoundError(err) {
		var twerr twirp.Error
		if errors.As(err, &twerr) && twerr.Msg() != "" {
			return errs.ErrRecordNotFound.WrapMsg(op + ": " + twerr.Msg())
		}
		return errs.ErrRecordNotFound.WrapMsg(op + ": " + err.Error())
	}
	return errs.WrapMsg(err, op)
}

func isEntityNotFoundMessage(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "room does not exist") ||
		strings.Contains(lower, "participant does not exist") ||
		strings.Contains(lower, "track not found") ||
		strings.Contains(lower, "track is not found") ||
		strings.Contains(lower, "room not found") ||
		strings.Contains(lower, "participant not found")
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errs.ErrRecordNotFound) || errs.IsCode(err, errs.RecordNotFoundError) {
		return true
	}
	var twerr twirp.Error
	if errors.As(err, &twerr) {
		if twerr.Code() == twirp.NotFound {
			return isEntityNotFoundMessage(twerr.Msg())
		}
		return false
	}
	return isEntityNotFoundMessage(err.Error())
}

func toHTTPURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "wss://"):
		return "https://" + trimmed[len("wss://"):]
	case strings.HasPrefix(lower, "ws://"):
		return "http://" + trimmed[len("ws://"):]
	default:
		return trimmed
	}
}

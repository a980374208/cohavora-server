// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package livekit provides the LiveKit SFU room client, token issuer,
// and revocable signaling admission reverse proxy.
package livekit

import (
	"context"
	"slices"

	lkproto "github.com/livekit/protocol/livekit"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

const (
	// AudioTrack identifies audio media tracks in stream moderation calls.
	AudioTrack = "audio"
	// VideoTrack identifies video media tracks in stream moderation calls.
	VideoTrack = "video"
	// AgentIdentityPrefix prefixes all AI room agent participant identities.
	AgentIdentityPrefix = "lk-agent-"
)

// AgentTokenOptions configures issuance of a minimal-privilege LiveKit AI agent JWT.
type AgentTokenOptions struct {
	RoomID         string
	AgentIdentity  string
	DisplayName    string
	OwnerUserID    string
	Role           string
	SourceLanguage string
	TargetLanguage string
	TTLSeconds     int64
}

// OnlineAgentInfo summarizes an active AI agent participant observed in a LiveKit room.
type OnlineAgentInfo struct {
	Identity       string
	Name           string
	OwnerUserID    string
	Role           string
	State          string
	TargetLanguage string
}

// MediaPublishGrant describes SFU media publishing permissions for a participant.
// When Restricted is true and CanPublish is true, Sources must be non-empty;
// when Sources is empty, CanPublish is forced false to avoid LiveKit's empty-list=all semantics.
type MediaPublishGrant struct {
	Restricted     bool
	CanPublish     bool
	CanPublishData bool
	Sources        []lkproto.TrackSource
}

// NormalizeTrackSources returns a deduplicated, canonically ordered copy of valid media sources.
func NormalizeTrackSources(sources []lkproto.TrackSource) []lkproto.TrackSource {
	if len(sources) == 0 {
		return nil
	}
	seen := make(map[lkproto.TrackSource]struct{}, len(sources))
	out := make([]lkproto.TrackSource, 0, len(sources))
	for _, s := range sources {
		if s == lkproto.TrackSource_UNKNOWN {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	if len(out) == 0 {
		return nil
	}
	return out
}

// FullMediaPublishGrant grants all standard meeting media sources (camera, mic, screen video/audio) plus data.
func FullMediaPublishGrant() MediaPublishGrant {
	return MediaPublishGrant{
		Restricted:     true,
		CanPublish:     true,
		CanPublishData: true,
		Sources: []lkproto.TrackSource{
			lkproto.TrackSource_CAMERA,
			lkproto.TrackSource_MICROPHONE,
			lkproto.TrackSource_SCREEN_SHARE,
			lkproto.TrackSource_SCREEN_SHARE_AUDIO,
		},
	}
}

// ComputeAttendeeMediaPublishGrant maps room attendee settings to an explicit SFU MediaPublishGrant.
// It keeps CanPublishData=true so chat/hand-raise/control packets stay functional even when all media is blocked.
func ComputeAttendeeMediaPublishGrant(canCamera, canMicrophone, canShareScreen bool) MediaPublishGrant {
	sources := make([]lkproto.TrackSource, 0, 4)
	if canCamera {
		sources = append(sources, lkproto.TrackSource_CAMERA)
	}
	if canMicrophone {
		sources = append(sources, lkproto.TrackSource_MICROPHONE)
	}
	if canShareScreen {
		sources = append(sources, lkproto.TrackSource_SCREEN_SHARE, lkproto.TrackSource_SCREEN_SHARE_AUDIO)
	}
	sources = NormalizeTrackSources(sources)
	if len(sources) == 0 {
		return MediaPublishGrant{
			Restricted:     true,
			CanPublish:     false,
			CanPublishData: true,
			Sources:        nil,
		}
	}
	return MediaPublishGrant{
		Restricted:     true,
		CanPublish:     true,
		CanPublishData: true,
		Sources:        sources,
	}
}

// EffectiveMediaGrant normalizes grant into concrete (canPublish, canPublishData, sources) values.
func EffectiveMediaGrant(grant MediaPublishGrant) (canPublish, canPublishData bool, sources []lkproto.TrackSource) {
	if !grant.Restricted {
		return true, true, nil
	}
	canPublishData = grant.CanPublishData
	sources = NormalizeTrackSources(grant.Sources)
	if !grant.CanPublish || len(sources) == 0 {
		return false, canPublishData, nil
	}
	return true, canPublishData, sources
}

// MediaPublishGrantMatchesPermission checks whether a LiveKit ParticipantPermission already matches grant.
func MediaPublishGrantMatchesPermission(grant MediaPublishGrant, perm *lkproto.ParticipantPermission) bool {
	if perm == nil {
		return false
	}
	canPublish, canPublishData, wantSources := EffectiveMediaGrant(grant)
	if !perm.GetCanSubscribe() || perm.GetCanPublishData() != canPublishData || perm.GetCanUpdateMetadata() {
		return false
	}
	if perm.GetCanPublish() != canPublish {
		return false
	}
	gotSources := NormalizeTrackSources(perm.GetCanPublishSources())
	if !canPublish {
		return len(gotSources) == 0
	}
	return slices.Equal(gotSources, wantSources)
}

// MeetingRTC defines the room lifecycle, media control, data channel, and token
// operations required by meeting, call, and agent services.
type MeetingRTC interface {
	GetJoinToken(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, isListener bool) (token, liveURL string, err error)
	GetJoinTokenWithGrant(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, grant MediaPublishGrant) (token, liveURL string, err error)
	GetAgentJoinToken(ctx context.Context, opts AgentTokenOptions) (token, liveURL string, expiresAt int64, err error)
	ListOnlineAgents(ctx context.Context, roomID string) ([]OnlineAgentInfo, error)
	CreateRoom(ctx context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, participantMeta *dto.ParticipantMetaData) (sid, token, liveURL string, err error)
	CreateRoomWithGrant(ctx context.Context, roomID, identity string, roomMeta *dto.MeetingMetadata, participantMeta *dto.ParticipantMetaData, grant MediaPublishGrant) (sid, token, liveURL string, err error)
	GetRoomData(ctx context.Context, roomID string) (*dto.MeetingMetadata, error)
	GetAllRooms(ctx context.Context) ([]*lkproto.Room, error)
	GetRoom(ctx context.Context, roomID string) (*lkproto.Room, error)
	RoomExists(ctx context.Context, roomID string) (string, error)
	UpdateMetadata(ctx context.Context, info *dto.MeetingMetadata) error
	CloseRoom(ctx context.Context, roomID string) error
	RemoveParticipant(ctx context.Context, roomID, userID string) error
	ToggleMediaStream(ctx context.Context, roomID, userID, mediaType string, mute bool) error
	UpdateParticipantPermission(ctx context.Context, roomID, userID string, grant MediaPublishGrant) error
	MuteDisallowedParticipantTracks(ctx context.Context, roomID, userID string, allowedSources []lkproto.TrackSource) error
	SendRoomData(ctx context.Context, roomID string, userIDs *[]string, notify *meetingnotify.NotifyMeetingData) error
	ListParticipants(ctx context.Context, roomID string) ([]*lkproto.ParticipantInfo, error)
	GetParticipantUserIDs(ctx context.Context, roomID string) ([]string, error)
	UpdateParticipantData(ctx context.Context, data *dto.ParticipantMetaData, roomID, userID string) error
	GetParticipantMetaData(ctx context.Context, roomID, userID string) (*dto.ParticipantMetaData, error)
}

// RevocableAdmission extends MeetingRTC with per-participant signaling generation
// tracking, invitation-bound token issuance, and immediate kick revocation.
type RevocableAdmission interface {
	KickParticipant(ctx context.Context, roomID, identity string) error
	EvictParticipantSession(ctx context.Context, roomID, identity string) error
	ClearParticipantBlock(ctx context.Context, roomID, identity string) error
	InvitationAdmissionVersion(ctx context.Context, roomID, identity string) (string, error)
	GetInvitedJoinToken(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, admissionVer string) (string, string, error)
	GetInvitedJoinTokenWithGrant(ctx context.Context, roomID, identity string, metadata *dto.ParticipantMetaData, admissionVer string, grant MediaPublishGrant) (string, string, error)
}

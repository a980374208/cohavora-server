// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package call

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

func validInviteKeyMessage(encoded string) bool {
	if len(encoded) != 44 {
		return false
	}
	value, err := base64.StdEncoding.Strict().DecodeString(encoded)
	return err == nil && len(value) == 32
}

func (s *Service) validateInviteKeyRoom(ctx context.Context, sess *dto.CallSessionDTO) error {
	if sess.KeyRoomSID == "" || s.rtc == nil {
		return errs.ErrCallPermissionDenied.WrapMsg("key confirmation required")
	}
	room, err := s.rtc.GetRoom(ctx, sess.MeetingID)
	if err != nil || room == nil || room.Sid != sess.KeyRoomSID {
		return errs.ErrCallNotFound.WrapMsg("meeting instance changed")
	}
	return nil
}

type inviteKeyState struct {
	dto.InviteKeyState
	CalleeSession string `json:"calleeSession"`
}

func (s *Service) advanceInviteKeyConfirmation(
	ctx context.Context,
	sess *dto.CallSessionDTO,
	userID string,
	req *dto.AcceptCallReq,
) (*dto.AcceptCallResp, error) {
	denied := errs.ErrCallPermissionDenied.WrapMsg("key confirmation request denied")
	sid := sessionIDFromContext(ctx)
	if s.rdb == nil || sid == "" || sess.Mode != dto.CallModeMeetingInvite ||
		!sess.E2EERequired || !validInviteKeyMessage(sess.KeyOffer) {
		return nil, denied
	}
	isCaller := userID == sess.CallerUserID
	if isCaller {
		callerSID := strings.TrimSpace(sess.CallerSessionID)
		if callerSID == "" {
			legacySID, err := s.rdb.Get(ctx, s.callRedisKey("caller_session", sess.CallID)).Result()
			if err != nil {
				return nil, denied
			}
			callerSID = strings.TrimSpace(legacySID)
		}
		if callerSID == "" || callerSID != sid {
			return nil, denied
		}
	} else if userID != sess.CalleeUserID {
		return nil, denied
	}

	key := s.callRedisKey("key_confirmation", sess.CallID)
	keySession := s.callRedisKey("session", sess.CallID)
	var result inviteKeyState
	update := func(tx *goredis.Tx) error {
		raw, err := tx.Get(ctx, keySession).Result()
		var current dto.CallSessionDTO
		if err != nil || json.Unmarshal([]byte(raw), &current) != nil ||
			current.State != dto.CallStateRinging || time.Now().UnixMilli() >= current.ExpiresAtMs {
			return errs.ErrCallAlreadyEnded.WrapMsg("invitation expired")
		}
		result = inviteKeyState{InviteKeyState: dto.InviteKeyState{Step: "offered"}}
		encoded, err := tx.Get(ctx, key).Result()
		if err == nil {
			if err := json.Unmarshal([]byte(encoded), &result); err != nil {
				return err
			}
		} else if !errors.Is(err, goredis.Nil) {
			return err
		}
		if !isCaller && result.CalleeSession != "" && result.CalleeSession != sid {
			return denied
		}
		switch req.KeyStep {
		case "status":
			return nil
		case "prove":
			if isCaller || result.Step != "offered" ||
				!validInviteKeyMessage(req.KeyMessage) || !validInviteKeyMessage(req.KeyProof) {
				return denied
			}
			result = inviteKeyState{
				InviteKeyState: dto.InviteKeyState{
					Step:    "proved",
					Message: req.KeyMessage,
					Proof:   req.KeyProof,
				},
				CalleeSession: sid,
			}
		case "confirm", "deny":
			if !isCaller || result.Step != "proved" ||
				(req.KeyStep == "confirm" && !validInviteKeyMessage(req.KeyProof)) {
				return denied
			}
			result.InviteKeyState = dto.InviteKeyState{Step: "denied"}
			if req.KeyStep == "confirm" {
				result.InviteKeyState = dto.InviteKeyState{Step: "confirmed", Proof: req.KeyProof}
			}
		default:
			return denied
		}
		value, err := json.Marshal(result)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			pipe.Set(ctx, key, value, callSessionHardTTL)
			return nil
		})
		return err
	}
	for i := 0; i < 3; i++ {
		err := s.rdb.Watch(ctx, update, keySession, key)
		if !errors.Is(err, goredis.TxFailedErr) {
			if err != nil {
				return nil, err
			}
			return &dto.AcceptCallResp{Session: sess.Public(), KeyState: &result.InviteKeyState}, nil
		}
	}
	return nil, denied
}

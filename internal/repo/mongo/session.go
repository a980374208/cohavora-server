// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	sessionCollectionName = "user_sessions"
	sessionTTLSeconds     = int32(7 * 24 * 3600) // 604800s
)

type sessionMongo struct {
	coll *mongo.Collection
}

// SessionIndexes returns the 6 required MongoDB indexes for `user_sessions` (including 604800s TTL).
func SessionIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "session_id", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "refresh_token_hash", Value: 1}},
			Options: options.Index().SetUnique(true).SetPartialFilterExpression(bson.M{
				"refresh_token_hash": bson.M{"$type": "string", "$gt": ""},
			}),
		},
		{
			Keys: bson.D{{Key: "prev_refresh_token_hash", Value: 1}},
			Options: options.Index().SetPartialFilterExpression(bson.M{
				"prev_refresh_token_hash": bson.M{"$type": "string", "$gt": ""},
			}),
		},
		{
			Keys: bson.D{
				{Key: "user_id", Value: 1},
				{Key: "status", Value: 1},
				{Key: "platform_group", Value: 1},
				{Key: "last_active_at_ms", Value: 1},
			},
		},
		{
			Keys: bson.D{
				{Key: "user_id", Value: 1},
				{Key: "device_id", Value: 1},
				{Key: "status", Value: 1},
			},
		},
		{
			Keys:    bson.D{{Key: "expire_at", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(sessionTTLSeconds),
		},
	}
}

// NewSessionDB initializes the MongoDB session repository and creates all required indexes.
func NewSessionDB(db *mongo.Database) (repo.SessionDB, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	coll := db.Collection(sessionCollectionName)
	if err := ensureIndexes(context.Background(), coll, SessionIndexes()); err != nil {
		return nil, err
	}
	return &sessionMongo{coll: coll}, nil
}

func (s *sessionMongo) Create(ctx context.Context, session *model.UserSession) error {
	if session == nil || session.SessionID == "" || session.UserID == "" {
		return errs.ErrArgs.WrapMsg("invalid user session")
	}
	if _, err := s.coll.InsertOne(ctx, session); err != nil {
		return mapMongoErr(err, "")
	}
	return nil
}

func (s *sessionMongo) TakeBySessionID(ctx context.Context, sessionID string) (*model.UserSession, error) {
	res, err := findOne[model.UserSession](ctx, s.coll, bson.M{"session_id": sessionID})
	if err != nil {
		return nil, mapMongoErr(err, "session not found")
	}
	return res, nil
}

func (s *sessionMongo) TakeByRefreshHash(ctx context.Context, rtHash string) (*model.UserSession, error) {
	if rtHash == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("empty refresh hash")
	}
	res, err := findOne[model.UserSession](ctx, s.coll, bson.M{"refresh_token_hash": rtHash})
	if err != nil {
		return nil, mapMongoErr(err, "session not found")
	}
	return res, nil
}

func (s *sessionMongo) TakeByPrevRefreshHash(ctx context.Context, prevRtHash string) (*model.UserSession, error) {
	if prevRtHash == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("empty prev refresh hash")
	}
	res, err := findOne[model.UserSession](ctx, s.coll, bson.M{"prev_refresh_token_hash": prevRtHash})
	if err != nil {
		return nil, mapMongoErr(err, "session not found")
	}
	return res, nil
}

func (s *sessionMongo) ListActiveByUserID(ctx context.Context, userID string) ([]*model.UserSession, error) {
	if userID == "" {
		return []*model.UserSession{}, nil
	}
	nowMs := time.Now().UnixMilli()
	filter := bson.M{
		"user_id":       userID,
		"status":        model.SessionStatusActive,
		"expires_at_ms": bson.M{"$gt": nowMs},
	}
	opts := options.Find().SetSort(bson.D{{Key: "last_active_at_ms", Value: -1}})
	return findMany[*model.UserSession](ctx, s.coll, filter, opts)
}

func (s *sessionMongo) ListActiveByUserAndGroup(ctx context.Context, userID, platformGroup string) ([]*model.UserSession, error) {
	if userID == "" {
		return []*model.UserSession{}, nil
	}
	nowMs := time.Now().UnixMilli()
	filter := bson.M{
		"user_id":        userID,
		"status":         model.SessionStatusActive,
		"platform_group": platformGroup,
		"expires_at_ms":  bson.M{"$gt": nowMs},
	}
	opts := options.Find().SetSort(bson.D{{Key: "last_active_at_ms", Value: 1}})
	return findMany[*model.UserSession](ctx, s.coll, filter, opts)
}

func (s *sessionMongo) CASRotateRefresh(
	ctx context.Context,
	sessionID string,
	expectedVersion int64,
	expectedCurHash string,
	newHash string,
	rotatedAtMs int64,
	graceUntilMs int64,
	newExpiresAtMs int64,
	newExpireAt time.Time,
	newAccessJTI string,
	unackedRotations int32,
	userAuthEpoch int64,
	clientIP string,
) (*model.UserSession, error) {
	filter := bson.M{
		"session_id":         sessionID,
		"status":             model.SessionStatusActive,
		"token_version":      expectedVersion,
		"refresh_token_hash": expectedCurHash,
	}
	if unackedRotations > 0 {
		filter["current_ver_acked"] = false
		filter["unacked_rotations"] = unackedRotations - 1
	}
	setDoc := bson.M{
		"prev_refresh_token_hash": expectedCurHash,
		"refresh_token_hash":      newHash,
		"prev_rotated_at_ms":      rotatedAtMs,
		"grace_until_ms":          graceUntilMs,
		"token_version":           expectedVersion + 1,
		"current_ver_acked":       false,
		"unacked_rotations":       unackedRotations,
		"user_auth_epoch":         userAuthEpoch,
		"access_jti":              newAccessJTI,
		"last_active_at_ms":       rotatedAtMs,
		"expires_at_ms":           newExpiresAtMs,
		"expire_at":               newExpireAt,
	}
	if clientIP != "" {
		setDoc["last_ip"] = clientIP
	}
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	var updated model.UserSession
	err := s.coll.FindOneAndUpdate(ctx, filter, bson.M{"$set": setDoc}, opts).Decode(&updated)
	if err != nil {
		return nil, mapMongoErr(err, "session cas conflict or revoked")
	}
	return &updated, nil
}

func (s *sessionMongo) MarkCurrentVerAcked(ctx context.Context, sessionID string, tokenVersion int64) error {
	filter := bson.M{
		"session_id":        sessionID,
		"token_version":     tokenVersion,
		"current_ver_acked": false,
	}
	update := bson.M{
		"$set": bson.M{
			"current_ver_acked": true,
			"unacked_rotations": 0,
		},
	}
	_, err := s.coll.UpdateOne(ctx, filter, update)
	return errs.Wrap(err)
}

func (s *sessionMongo) RevokeBySessionIDs(ctx context.Context, sessionIDs []string, reason string, revokedAtMs int64, expireAt time.Time) error {
	if len(sessionIDs) == 0 {
		return nil
	}
	filter := bson.M{
		"session_id": bson.M{"$in": sessionIDs},
		"status":     model.SessionStatusActive,
	}
	update := bson.M{
		"$set": bson.M{
			"status":         model.SessionStatusRevoked,
			"revoked_reason": reason,
			"revoked_at_ms":  revokedAtMs,
			"expire_at":      expireAt,
		},
	}
	_, err := s.coll.UpdateMany(ctx, filter, update)
	return errs.Wrap(err)
}

func (s *sessionMongo) RevokeAllByUserID(ctx context.Context, userID string, reason string, revokedAtMs int64, expireAt time.Time) ([]*model.UserSession, error) {
	if userID == "" {
		return nil, nil
	}
	active, err := s.ListActiveByUserID(ctx, userID)
	if err != nil {
		return nil, err
	}
	if len(active) == 0 {
		return []*model.UserSession{}, nil
	}
	ids := make([]string, 0, len(active))
	for _, sess := range active {
		ids = append(ids, sess.SessionID)
	}
	if err := s.RevokeBySessionIDs(ctx, ids, reason, revokedAtMs, expireAt); err != nil {
		return nil, err
	}
	return active, nil
}

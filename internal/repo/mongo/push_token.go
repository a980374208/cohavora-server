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

const pushTokenCollectionName = "push_device_tokens"

type pushTokenMongo struct {
	coll *mongo.Collection
}

// PushTokenIndexes returns the 3 required MongoDB indexes for `push_device_tokens`.
func PushTokenIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "device_id", Value: 1}, {Key: "provider", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "user_id", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "provider", Value: 1}, {Key: "token", Value: 1}},
		},
	}
}

// NewPushTokenDB initializes the MongoDB push token repository and creates required indexes.
func NewPushTokenDB(db *mongo.Database) (repo.PushTokenDB, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	coll := db.Collection(pushTokenCollectionName)
	if err := ensureIndexes(context.Background(), coll, PushTokenIndexes()); err != nil {
		return nil, err
	}
	return &pushTokenMongo{coll: coll}, nil
}

func (p *pushTokenMongo) Upsert(ctx context.Context, rec *model.PushDeviceToken) error {
	if rec == nil || rec.UserID == "" || rec.DeviceID == "" || rec.Provider == "" || rec.Token == "" {
		return errs.ErrArgs.WrapMsg("invalid push token record")
	}
	updatedAt := rec.UpdatedAtMs
	if updatedAt <= 0 {
		updatedAt = time.Now().UnixMilli()
	}

	// Reassign ownership atomically at logical boundary: remove stale bindings
	// sharing the same (provider, token) across another device or another account
	// so switching accounts on a device never leaks pushes to the previous account.
	staleFilter := bson.M{
		"provider": rec.Provider,
		"token":    rec.Token,
		"$or": []bson.M{
			{"device_id": bson.M{"$ne": rec.DeviceID}},
			{"user_id": bson.M{"$ne": rec.UserID}},
		},
	}
	if _, err := p.coll.DeleteMany(ctx, staleFilter); err != nil {
		return errs.Wrap(err)
	}

	filter := bson.M{
		"device_id": rec.DeviceID,
		"provider":  rec.Provider,
	}
	update := bson.M{
		"$set": bson.M{
			"user_id":       rec.UserID,
			"device_id":     rec.DeviceID,
			"platform":      rec.Platform,
			"provider":      rec.Provider,
			"token":         rec.Token,
			"app_id":        rec.AppID,
			"sandbox":       rec.Sandbox,
			"updated_at_ms": updatedAt,
		},
	}
	if _, err := p.coll.UpdateOne(ctx, filter, update, options.Update().SetUpsert(true)); err != nil {
		return errs.Wrap(err)
	}
	return nil
}

func (p *pushTokenMongo) Delete(ctx context.Context, userID, deviceID, provider string) error {
	if userID == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}
	filter := bson.M{"user_id": userID}
	if deviceID != "" {
		filter["device_id"] = deviceID
	}
	if provider != "" {
		filter["provider"] = provider
	}
	if _, err := p.coll.DeleteMany(ctx, filter); err != nil {
		return errs.Wrap(err)
	}
	return nil
}

func (p *pushTokenMongo) DeleteByUserID(ctx context.Context, userID string) error {
	if userID == "" {
		return nil
	}
	if _, err := p.coll.DeleteMany(ctx, bson.M{"user_id": userID}); err != nil {
		return errs.Wrap(err)
	}
	return nil
}

func (p *pushTokenMongo) DeleteByProviderToken(ctx context.Context, provider, token string) error {
	if provider == "" || token == "" {
		return nil
	}
	if _, err := p.coll.DeleteMany(ctx, bson.M{
		"provider": provider,
		"token":    token,
	}); err != nil {
		return errs.Wrap(err)
	}
	return nil
}

func (p *pushTokenMongo) FindByUserID(ctx context.Context, userID string) ([]*model.PushDeviceToken, error) {
	if userID == "" {
		return nil, nil
	}
	return findMany[*model.PushDeviceToken](ctx, p.coll, bson.M{"user_id": userID})
}

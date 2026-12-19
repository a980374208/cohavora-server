// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	meetingCollectionName     = "meeting"
	meetingMetaCollectionName = "meeting_meta"
	meetingIDSeqDocID         = "meeting_id_seq"
)

type meetingMongo struct {
	coll     *mongo.Collection
	metaColl *mongo.Collection
}

// MeetingIndexes returns the 4 required MongoDB indexes for the `meeting` collection.
func MeetingIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "meeting_id", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "creator_user_id", Value: 1}, {Key: "status", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "invitee_user_ids", Value: 1}, {Key: "status", Value: 1}, {Key: "scheduled_time", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "status", Value: 1}, {Key: "scheduled_time", Value: 1}},
		},
	}
}

// NewMeetingDB initializes the MongoDB meeting repository and creates all required `meeting` indexes.
func NewMeetingDB(db *mongo.Database) (repo.MeetingDB, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	coll := db.Collection(meetingCollectionName)
	if err := ensureIndexes(context.Background(), coll, MeetingIndexes()); err != nil {
		return nil, err
	}
	return &meetingMongo{
		coll:     coll,
		metaColl: db.Collection(meetingMetaCollectionName),
	}, nil
}

func (m *meetingMongo) Create(ctx context.Context, meetings []*model.MeetingInfo) error {
	if len(meetings) == 0 {
		return nil
	}
	docs := make([]any, 0, len(meetings))
	for _, item := range meetings {
		if item == nil || strings.TrimSpace(item.MeetingID) == "" {
			return errs.ErrArgs.WrapMsg("meeting and meeting_id are required")
		}
		docs = append(docs, item)
	}
	if _, err := m.coll.InsertMany(ctx, docs); err != nil {
		return mapMongoErr(err, "")
	}
	return nil
}

func (m *meetingMongo) Delete(ctx context.Context, meetingID string) error {
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return errs.ErrArgs.WrapMsg("meetingID is required")
	}
	if _, err := m.coll.DeleteOne(ctx, bson.M{"meeting_id": meetingID}); err != nil {
		return errs.Wrap(err)
	}
	return nil
}

func (m *meetingMongo) Take(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	res, err := findOne[model.MeetingInfo](ctx, m.coll, bson.M{"meeting_id": meetingID})
	if err != nil {
		return nil, mapMongoErr(err, "meeting not found")
	}
	return res, nil
}

func (m *meetingMongo) TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	filter := bson.M{
		"meeting_id":   meetingID,
		"meeting_type": bson.M{"$ne": model.MeetingTypeDirectCall},
	}
	res, err := findOne[model.MeetingInfo](ctx, m.coll, filter)
	if err != nil {
		return nil, mapMongoErr(err, "meeting not found")
	}
	return res, nil
}

func (m *meetingMongo) FindByMeetingIDs(ctx context.Context, meetingIDs []string) ([]*model.MeetingInfo, error) {
	clean := deduplicateNonEmpty(meetingIDs)
	if len(clean) == 0 {
		return []*model.MeetingInfo{}, nil
	}
	return findMany[*model.MeetingInfo](ctx, m.coll, bson.M{"meeting_id": bson.M{"$in": clean}})
}

func (m *meetingMongo) FindByCreatorAndStatus(ctx context.Context, creatorUserID string, statuses []string) ([]*model.MeetingInfo, error) {
	creatorUserID = strings.TrimSpace(creatorUserID)
	if creatorUserID == "" {
		return []*model.MeetingInfo{}, nil
	}
	filter := bson.M{
		"creator_user_id": creatorUserID,
		"meeting_type":    bson.M{"$ne": model.MeetingTypeDirectCall},
	}
	if clean := deduplicateNonEmpty(statuses); len(clean) > 0 {
		filter["status"] = bson.M{"$in": clean}
	}
	opts := options.Find().SetSort(bson.D{{Key: "scheduled_time", Value: 1}, {Key: "meeting_id", Value: 1}})
	return findMany[*model.MeetingInfo](ctx, m.coll, filter, opts)
}

func (m *meetingMongo) FindVisibleMeetings(ctx context.Context, userID string, statuses []string) ([]*model.MeetingInfo, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return []*model.MeetingInfo{}, nil
	}
	filter := bson.M{
		"meeting_type": bson.M{"$ne": model.MeetingTypeDirectCall},
		"$or": []bson.M{
			{"creator_user_id": userID},
			{"invitee_user_ids": userID},
		},
	}
	if clean := deduplicateNonEmpty(statuses); len(clean) > 0 {
		filter["status"] = bson.M{"$in": clean}
	}
	opts := options.Find().SetSort(bson.D{{Key: "scheduled_time", Value: 1}, {Key: "meeting_id", Value: 1}})
	return findMany[*model.MeetingInfo](ctx, m.coll, filter, opts)
}

func (m *meetingMongo) FindByStatus(ctx context.Context, statuses []string) ([]*model.MeetingInfo, error) {
	filter := bson.M{}
	if clean := deduplicateNonEmpty(statuses); len(clean) > 0 {
		filter["status"] = bson.M{"$in": clean}
	}
	opts := options.Find().SetSort(bson.D{{Key: "scheduled_time", Value: 1}, {Key: "meeting_id", Value: 1}})
	return findMany[*model.MeetingInfo](ctx, m.coll, filter, opts)
}

func (m *meetingMongo) Update(ctx context.Context, meetingID string, fields map[string]any) error {
	meetingID = strings.TrimSpace(meetingID)
	if meetingID == "" {
		return errs.ErrArgs.WrapMsg("meetingID is required")
	}
	if len(fields) == 0 {
		return nil
	}
	setDoc := make(bson.M, len(fields))
	for k, v := range fields {
		setDoc[k] = v
	}
	res, err := m.coll.UpdateOne(ctx, bson.M{"meeting_id": meetingID}, bson.M{"$set": setDoc})
	if err != nil {
		return mapMongoErr(err, "meeting not found")
	}
	if res.MatchedCount == 0 {
		return errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	return nil
}

var _ repo.MeetingConditionalUpdater = (*meetingMongo)(nil)

func (m *meetingMongo) UpdateIfStatus(ctx context.Context, meetingID, expectedStatus string, fields map[string]any) (bool, error) {
	meetingID = strings.TrimSpace(meetingID)
	expectedStatus = strings.TrimSpace(expectedStatus)
	if meetingID == "" || expectedStatus == "" {
		return false, errs.ErrArgs.WrapMsg("meetingID and expectedStatus are required")
	}
	if len(fields) == 0 {
		return false, nil
	}
	setDoc := make(bson.M, len(fields))
	for k, v := range fields {
		setDoc[k] = v
	}
	res, err := m.coll.UpdateOne(
		ctx,
		bson.M{"meeting_id": meetingID, "status": expectedStatus},
		bson.M{"$set": setDoc},
	)
	if err != nil {
		return false, mapMongoErr(err, "meeting not found")
	}
	return res.MatchedCount > 0, nil
}

func (m *meetingMongo) NextMeetingID(ctx context.Context) (string, error) {
	seq, err := m.incMeetingSeq(ctx)
	if err == nil {
		return formatMeetingIDSeq(seq), nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return "", errs.Wrap(err)
	}

	maxExisting, err := m.maxExistingNumericMeetingID(ctx)
	if err != nil {
		return "", err
	}

	_, seedErr := m.metaColl.UpdateOne(
		ctx,
		bson.M{"_id": meetingIDSeqDocID},
		bson.M{"$setOnInsert": model.UserMeta{ID: meetingIDSeqDocID, Seq: maxExisting}},
		options.Update().SetUpsert(true),
	)
	if seedErr != nil && !mongo.IsDuplicateKeyError(seedErr) {
		return "", errs.Wrap(seedErr)
	}

	seq, err = m.incMeetingSeq(ctx)
	if err != nil {
		return "", errs.Wrap(err)
	}
	return formatMeetingIDSeq(seq), nil
}

func (m *meetingMongo) incMeetingSeq(ctx context.Context) (int64, error) {
	var meta model.UserMeta
	err := m.metaColl.FindOneAndUpdate(
		ctx,
		bson.M{"_id": meetingIDSeqDocID},
		bson.M{"$inc": bson.M{"seq": int64(1)}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&meta)
	if err != nil {
		return 0, err
	}
	return meta.Seq, nil
}

func (m *meetingMongo) maxExistingNumericMeetingID(ctx context.Context) (int64, error) {
	cursor, err := m.coll.Find(
		ctx,
		bson.M{"meeting_id": primitive.Regex{Pattern: `^[0-9]+$`}},
		options.Find().SetProjection(bson.M{"meeting_id": 1}),
	)
	if err != nil {
		return 0, errs.Wrap(err)
	}
	defer cursor.Close(ctx)

	var maxSeq int64
	for cursor.Next(ctx) {
		var row struct {
			MeetingID string `bson:"meeting_id"`
		}
		if err := cursor.Decode(&row); err != nil {
			return 0, errs.Wrap(err)
		}
		if n, ok := parseNumericUserID(row.MeetingID); ok && n > maxSeq {
			maxSeq = n
		}
	}
	if err := cursor.Err(); err != nil {
		return 0, errs.Wrap(err)
	}
	return maxSeq, nil
}

func formatMeetingIDSeq(seq int64) string {
	return fmt.Sprintf("%09d", seq)
}

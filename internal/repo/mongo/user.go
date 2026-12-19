// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	userCollectionName     = "user"
	userMetaCollectionName = "user_meta"
	userIDSeqDocID         = "user_id_seq"
	maxKeywordRunes        = 100
)

type userMongo struct {
	coll     *mongo.Collection
	metaColl *mongo.Collection
}

// UserIndexes returns the 6 required MongoDB indexes for the `user` collection.
func UserIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "user_id", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
		{
			Keys: bson.D{{Key: "account", Value: 1}},
			Options: options.Index().
				SetUnique(true).
				SetPartialFilterExpression(bson.M{"account": bson.M{"$type": "string", "$gt": ""}}),
		},
		{
			Keys: bson.D{{Key: "search_tokens", Value: 1}, {Key: "status", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "primary_dept_ids", Value: 1}, {Key: "status", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "employee_no", Value: 1}},
			Options: options.Index().
				SetPartialFilterExpression(bson.M{"employee_no": bson.M{"$type": "string", "$gt": ""}}),
		},
		{
			Keys: bson.D{{Key: "email", Value: 1}},
			Options: options.Index().
				SetPartialFilterExpression(bson.M{"email": bson.M{"$type": "string", "$gt": ""}}),
		},
	}
}

// NewUserDB initializes the MongoDB user repository and creates all required `user` indexes.
func NewUserDB(db *mongo.Database) (repo.UserDB, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	coll := db.Collection(userCollectionName)
	if err := ensureIndexes(context.Background(), coll, UserIndexes()); err != nil {
		return nil, err
	}
	return &userMongo{
		coll:     coll,
		metaColl: db.Collection(userMetaCollectionName),
	}, nil
}

func (u *userMongo) Create(ctx context.Context, users []*model.User) error {
	if len(users) == 0 {
		return nil
	}
	now := time.Now().UnixMilli()
	docs := make([]any, 0, len(users))
	for _, item := range users {
		if item == nil || strings.TrimSpace(item.UserID) == "" {
			return errs.ErrArgs.WrapMsg("user and user_id are required")
		}
		cp := *item
		if cp.UpdatedAt == 0 {
			cp.UpdatedAt = now
		}
		if len(cp.SearchTokens) == 0 {
			// BuildSearchTokens never indexes user_id.
			cp.SearchTokens = model.BuildSearchTokens(&cp)
		}
		docs = append(docs, &cp)
	}
	if _, err := u.coll.InsertMany(ctx, docs); err != nil {
		return mapMongoErr(err, "")
	}
	return nil
}

func (u *userMongo) TakeByUserID(ctx context.Context, userID string) (*model.User, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	res, err := findOne[model.User](ctx, u.coll, bson.M{"user_id": userID})
	if err != nil {
		return nil, mapMongoErr(err, "user not found")
	}
	return res, nil
}

func (u *userMongo) TakeByAccount(ctx context.Context, account string) (*model.User, error) {
	account = strings.TrimSpace(account)
	if account == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	res, err := findOne[model.User](ctx, u.coll, bson.M{"account": account})
	if err != nil {
		return nil, mapMongoErr(err, "user not found")
	}
	return res, nil
}

func (u *userMongo) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	id := strings.TrimSpace(identifier)
	if id == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	filter := bson.M{
		"$or": []bson.M{
			{"user_id": id},
			{"account": id},
			{"employee_no": id},
			{"email": id},
		},
	}
	res, err := findOne[model.User](ctx, u.coll, filter)
	if err != nil {
		return nil, mapMongoErr(err, "user not found")
	}
	return res, nil
}

func (u *userMongo) Find(ctx context.Context, userIDs []string) ([]*model.User, error) {
	clean := deduplicateNonEmpty(userIDs)
	if len(clean) == 0 {
		return []*model.User{}, nil
	}
	return findMany[*model.User](ctx, u.coll, bson.M{"user_id": bson.M{"$in": clean}})
}

func (u *userMongo) FindByAccounts(ctx context.Context, accounts []string) ([]*model.User, error) {
	clean := deduplicateNonEmpty(accounts)
	if len(clean) == 0 {
		return []*model.User{}, nil
	}
	return findMany[*model.User](ctx, u.coll, bson.M{"account": bson.M{"$in": clean}})
}

func (u *userMongo) UpdateByMap(ctx context.Context, userID string, args map[string]any) error {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}
	if len(args) == 0 {
		return nil
	}
	setDoc := make(bson.M, len(args)+1)
	for k, v := range args {
		setDoc[k] = v
	}
	if _, ok := setDoc["updated_at"]; !ok {
		setDoc["updated_at"] = time.Now().UnixMilli()
	}

	res, err := u.coll.UpdateOne(ctx, bson.M{"user_id": userID}, bson.M{"$set": setDoc})
	if err != nil {
		return mapMongoErr(err, "user not found")
	}
	if res.MatchedCount == 0 {
		return errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	return nil
}

func (u *userMongo) IncrementAuthEpoch(ctx context.Context, userID string) (int64, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return 0, errs.ErrArgs.WrapMsg("userID is required")
	}
	var updated model.User
	err := u.coll.FindOneAndUpdate(
		ctx,
		bson.M{"user_id": userID},
		bson.M{
			"$inc": bson.M{"auth_epoch": int64(1)},
			"$set": bson.M{"updated_at": time.Now().UnixMilli()},
		},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if err != nil {
		return 0, mapMongoErr(err, "user not found")
	}
	return updated.AuthEpoch, nil
}

func (u *userMongo) UpdateStatusAndBumpEpoch(ctx context.Context, userID string, status int32) (int64, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return 0, errs.ErrArgs.WrapMsg("userID is required")
	}
	var updated model.User
	err := u.coll.FindOneAndUpdate(
		ctx,
		bson.M{"user_id": userID},
		bson.M{
			"$set": bson.M{
				"status":     status,
				"updated_at": time.Now().UnixMilli(),
			},
			"$inc": bson.M{"auth_epoch": int64(1)},
		},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if err != nil {
		return 0, mapMongoErr(err, "user not found")
	}
	return updated.AuthEpoch, nil
}

func (u *userMongo) SearchByPrefix(ctx context.Context, keyword string, deptID string, restrictUserIDs []string, offset, limit int64) ([]*model.User, int64, error) {
	filter, empty := buildPrefixSearchFilter(keyword, deptID, restrictUserIDs)
	if empty {
		return []*model.User{}, 0, nil
	}
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 50
	} else if limit > 200 {
		limit = 200
	}

	total, err := u.coll.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, errs.Wrap(err)
	}
	if total == 0 {
		return []*model.User{}, 0, nil
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "nickname", Value: 1}, {Key: "user_id", Value: 1}}).
		SetSkip(offset).
		SetLimit(limit)
	users, err := findMany[*model.User](ctx, u.coll, filter, opts)
	if err != nil {
		return nil, 0, err
	}
	return users, total, nil
}

func (u *userMongo) ListAll(ctx context.Context, keyword string, offset, limit int64) ([]*model.User, int64, error) {
	filter := buildListAllFilter(keyword)
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 100
	} else if limit > 5000 {
		limit = 5000
	}

	total, err := u.coll.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, errs.Wrap(err)
	}
	if total == 0 {
		return []*model.User{}, 0, nil
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "user_id", Value: 1}}).
		SetSkip(offset).
		SetLimit(limit)
	users, err := findMany[*model.User](ctx, u.coll, filter, opts)
	if err != nil {
		return nil, 0, err
	}
	return users, total, nil
}

var _ repo.UserCursorScanner = (*userMongo)(nil)

func (u *userMongo) ListAfterUserID(ctx context.Context, afterUserID string, limit int64) ([]*model.User, error) {
	afterUserID = strings.TrimSpace(afterUserID)
	if limit <= 0 {
		limit = 2000
	} else if limit > 5000 {
		limit = 5000
	}
	filter := bson.M{}
	if afterUserID != "" {
		filter["user_id"] = bson.M{"$gt": afterUserID}
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "user_id", Value: 1}}).
		SetLimit(limit)
	return findMany[*model.User](ctx, u.coll, filter, opts)
}

func (u *userMongo) Count(ctx context.Context) (int64, error) {
	n, err := u.coll.CountDocuments(ctx, bson.M{})
	if err != nil {
		return 0, errs.Wrap(err)
	}
	return n, nil
}

func (u *userMongo) NextUserID(ctx context.Context) (string, error) {
	seq, err := u.incUserSeq(ctx)
	if err == nil {
		return formatUserIDSeq(seq), nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return "", errs.Wrap(err)
	}

	maxExisting, err := u.maxExistingNumericUserID(ctx)
	if err != nil {
		return "", err
	}

	_, seedErr := u.metaColl.UpdateOne(
		ctx,
		bson.M{"_id": userIDSeqDocID},
		bson.M{"$setOnInsert": model.UserMeta{ID: userIDSeqDocID, Seq: maxExisting}},
		options.Update().SetUpsert(true),
	)
	if seedErr != nil && !mongo.IsDuplicateKeyError(seedErr) {
		return "", errs.Wrap(seedErr)
	}

	seq, err = u.incUserSeq(ctx)
	if err != nil {
		return "", errs.Wrap(err)
	}
	return formatUserIDSeq(seq), nil
}

func (u *userMongo) incUserSeq(ctx context.Context) (int64, error) {
	var meta model.UserMeta
	err := u.metaColl.FindOneAndUpdate(
		ctx,
		bson.M{"_id": userIDSeqDocID},
		bson.M{"$inc": bson.M{"seq": int64(1)}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&meta)
	if err != nil {
		return 0, err
	}
	return meta.Seq, nil
}

func (u *userMongo) maxExistingNumericUserID(ctx context.Context) (int64, error) {
	cursor, err := u.coll.Find(
		ctx,
		bson.M{"user_id": primitive.Regex{Pattern: `^[0-9]+$`}},
		options.Find().SetProjection(bson.M{"user_id": 1}),
	)
	if err != nil {
		return 0, errs.Wrap(err)
	}
	defer cursor.Close(ctx)

	var maxSeq int64
	for cursor.Next(ctx) {
		var row struct {
			UserID string `bson:"user_id"`
		}
		if err := cursor.Decode(&row); err != nil {
			return 0, errs.Wrap(err)
		}
		if n, ok := parseNumericUserID(row.UserID); ok && n > maxSeq {
			maxSeq = n
		}
	}
	if err := cursor.Err(); err != nil {
		return 0, errs.Wrap(err)
	}
	return maxSeq, nil
}

func formatUserIDSeq(seq int64) string {
	return fmt.Sprintf("%08d", seq)
}

func parseNumericUserID(raw string) (int64, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false
	}
	for _, r := range trimmed {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func buildPrefixSearchFilter(keyword string, deptID string, restrictUserIDs []string) (bson.M, bool) {
	if restrictUserIDs != nil && len(restrictUserIDs) == 0 {
		return nil, true
	}
	filter := bson.M{
		"status": model.UserStatusActive,
	}
	if kw := strings.ToLower(trimRunes(keyword, maxKeywordRunes)); kw != "" {
		// Anchored lowercase regex lets MongoDB use the compound {search_tokens: 1, status: 1} prefix index.
		filter["search_tokens"] = primitive.Regex{Pattern: "^" + regexp.QuoteMeta(kw)}
	}
	if trimmedDept := strings.TrimSpace(deptID); trimmedDept != "" {
		filter["primary_dept_ids"] = trimmedDept
	}
	if restrictUserIDs != nil {
		clean := deduplicateNonEmpty(restrictUserIDs)
		if len(clean) == 0 {
			return nil, true
		}
		filter["user_id"] = bson.M{"$in": clean}
	}
	return filter, false
}

func buildListAllFilter(keyword string) bson.M {
	kw := trimRunes(keyword, maxKeywordRunes)
	if kw == "" {
		return bson.M{}
	}
	re := primitive.Regex{Pattern: regexp.QuoteMeta(kw), Options: "i"}
	return bson.M{
		"$or": []bson.M{
			{"user_id": re},
			{"account": re},
			{"nickname": re},
			{"employee_no": re},
			{"email": re},
		},
	}
}

func trimRunes(s string, maxLen int) string {
	r := []rune(strings.TrimSpace(s))
	if maxLen > 0 && len(r) > maxLen {
		return string(r[:maxLen])
	}
	return string(r)
}

// LegacySearchTokenFilter matches user documents whose search_tokens still contain their own lowercase user_id.
func LegacySearchTokenFilter() bson.M {
	return bson.M{
		"user_id":         bson.M{"$type": "string", "$gt": ""},
		"search_tokens.0": bson.M{"$exists": true},
		"$expr": bson.M{
			"$in": bson.A{
				bson.M{"$toLower": "$user_id"},
				bson.M{"$cond": bson.A{bson.M{"$isArray": "$search_tokens"}, "$search_tokens", bson.A{}}},
			},
		},
	}
}

// FindLegacySearchTokenUsers loads user documents matching LegacySearchTokenFilter.
func FindLegacySearchTokenUsers(ctx context.Context, db *mongo.Database) ([]*model.User, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	return findMany[*model.User](ctx, db.Collection(userCollectionName), LegacySearchTokenFilter())
}

// PullLegacyUserIDTokens atomically removes obsolete user_id tokens from a user's search_tokens
// only when the stored search_tokens array still matches the observed snapshot.
func PullLegacyUserIDTokens(ctx context.Context, db *mongo.Database, user *model.User, remove []string) error {
	if db == nil {
		return errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	if user == nil || len(remove) == 0 {
		return nil
	}
	res, err := db.Collection(userCollectionName).UpdateOne(
		ctx,
		bson.M{"user_id": user.UserID, "search_tokens": user.SearchTokens},
		bson.M{"$pullAll": bson.M{"search_tokens": remove}},
	)
	if err != nil {
		return errs.Wrap(err)
	}
	if res.MatchedCount != 1 {
		return errors.New("concurrent change")
	}
	return nil
}

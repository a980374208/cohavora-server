// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	dmThreadCollectionName       = "dm_thread"
	dmThreadMemberCollectionName = "dm_thread_member"
	dmMessageCollectionName      = "dm_message"
	dmSeqCollectionName          = "dm_seq"
)

var _ repo.DirectMessageDB = (*DirectMessageMongo)(nil)

// DirectMessageMongo implements repo.DirectMessageDB over MongoDB collections.
type DirectMessageMongo struct {
	tx         repo.TxRunner
	threadColl *mongo.Collection
	memberColl *mongo.Collection
	msgColl    *mongo.Collection
	seqColl    *mongo.Collection
}

// DmThreadIndexes returns the required indexes for `dm_thread`.
func DmThreadIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "thread_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "user_ids", Value: 1}, {Key: "last_msg_at_ms", Value: -1}}},
	}
}

// DmThreadMemberIndexes returns the required indexes for `dm_thread_member`.
func DmThreadMemberIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "thread_id", Value: 1}, {Key: "user_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "closed", Value: 1}, {Key: "updated_at_ms", Value: -1}}},
	}
}

// DmMessageIndexes returns the required indexes for `dm_message`.
func DmMessageIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "message_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "thread_id", Value: 1}, {Key: "seq", Value: 1}}, Options: options.Index().SetUnique(true)},
		{
			Keys: bson.D{{Key: "thread_id", Value: 1}, {Key: "sender_user_id", Value: 1}, {Key: "client_msg_id", Value: 1}},
			Options: options.Index().
				SetUnique(true).
				SetPartialFilterExpression(bson.M{"client_msg_id": bson.M{"$type": "string", "$gt": ""}}),
		},
		{
			Keys:    bson.D{{Key: "index_pending", Value: 1}, {Key: "message_id", Value: 1}},
			Options: options.Index().SetPartialFilterExpression(bson.M{"index_pending": true}),
		},
	}
}

// NewDirectMessageDB initializes DirectMessageMongo and ensures required collection indexes.
func NewDirectMessageDB(db *mongo.Database) (repo.DirectMessageDB, error) {
	return NewDirectMessageDBWithTx(db, nil)
}

// NewDirectMessageDBWithTx initializes DirectMessageMongo with an optional TxRunner and ensures required collection indexes.
func NewDirectMessageDBWithTx(db *mongo.Database, tx repo.TxRunner) (repo.DirectMessageDB, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	ctx := context.Background()
	d := &DirectMessageMongo{
		tx:         tx,
		threadColl: db.Collection(dmThreadCollectionName),
		memberColl: db.Collection(dmThreadMemberCollectionName),
		msgColl:    db.Collection(dmMessageCollectionName),
		seqColl:    db.Collection(dmSeqCollectionName),
	}
	if err := ensureIndexes(ctx, d.threadColl, DmThreadIndexes()); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, d.memberColl, DmThreadMemberIndexes()); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, d.msgColl, DmMessageIndexes()); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *DirectMessageMongo) runTx(ctx context.Context, fn func(context.Context) error) error {
	if d != nil && d.tx != nil {
		return d.tx.Transaction(ctx, fn)
	}
	return fn(ctx)
}

// GetThread loads a 1v1 thread by thread_id.
func (d *DirectMessageMongo) GetThread(ctx context.Context, threadID string) (*model.DmThread, error) {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("dm thread not found")
	}
	th, err := findOne[model.DmThread](ctx, d.threadColl, bson.M{"thread_id": threadID})
	if err != nil {
		return nil, mapMongoErr(err, "dm thread not found")
	}
	return th, nil
}

// EnsureThread atomically gets or creates the canonical 1v1 thread for userAID and userBID.
func (d *DirectMessageMongo) EnsureThread(ctx context.Context, userAID, userBID string, nowMs int64) (*model.DmThread, error) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	threadID, lowID, highID := model.CanonicalDmThreadID(userAID, userBID)
	if lowID == "" || highID == "" || lowID == highID {
		return nil, errs.ErrArgs.WrapMsg("two distinct user IDs are required")
	}
	var out model.DmThread
	err := d.threadColl.FindOneAndUpdate(
		ctx,
		bson.M{"thread_id": threadID},
		bson.M{
			"$setOnInsert": bson.M{
				"thread_id":      threadID,
				"user_ids":       []string{lowID, highID},
				"is_system":      false,
				"system_badge":   "",
				"last_seq":       int64(0),
				"last_preview":   "",
				"last_msg_at_ms": int64(0),
				"created_at_ms":  nowMs,
				"updated_at_ms":  nowMs,
			},
		},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&out)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	return &out, nil
}

// GetMemberState fetches per-user visibility and read cursor state on threadID, returning (nil, nil) if not yet initialized.
func (d *DirectMessageMongo) GetMemberState(ctx context.Context, threadID, userID string) (*model.DmThreadMemberState, error) {
	st, err := findOne[model.DmThreadMemberState](ctx, d.memberColl, bson.M{
		"thread_id": strings.TrimSpace(threadID),
		"user_id":   strings.TrimSpace(userID),
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, errs.Wrap(err)
	}
	return st, nil
}

// UpsertMemberState creates or updates a user's DM thread visibility and read cursor state.
func (d *DirectMessageMongo) UpsertMemberState(ctx context.Context, state *model.DmThreadMemberState) error {
	if state == nil {
		return errs.ErrArgs.WrapMsg("member state is nil")
	}
	if state.UpdatedAtMs <= 0 {
		state.UpdatedAtMs = time.Now().UnixMilli()
	}
	// Merge atomically so a stale repair cannot undo a later close or read.
	// A user action at the same sequence also takes priority over a send.
	comparison := "$gte"
	if state.FromMessage {
		comparison = "$gt"
	}
	visibilitySeq := bson.M{"$ifNull": bson.A{"$visibility_seq", int64(0)}}
	applyVisibility := bson.M{comparison: bson.A{state.VisibilitySeq, visibilitySeq}}
	var merged model.DmThreadMemberState
	err := d.memberColl.FindOneAndUpdate(
		ctx,
		bson.M{"thread_id": state.ThreadID, "user_id": state.UserID},
		mongo.Pipeline{{{Key: "$set", Value: bson.M{
			"peer_user_id":   bson.M{"$literal": state.PeerUserID},
			"closed":         bson.M{"$cond": bson.A{applyVisibility, state.Closed, bson.M{"$ifNull": bson.A{"$closed", false}}}},
			"visibility_seq": bson.M{"$max": bson.A{visibilitySeq, state.VisibilitySeq}},
			"last_read_seq":  bson.M{"$max": bson.A{"$last_read_seq", state.LastReadSeq}},
			"updated_at_ms":  bson.M{"$max": bson.A{"$updated_at_ms", state.UpdatedAtMs}},
		}}}},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&merged)
	if err != nil {
		return errs.Wrap(err)
	}
	*state = merged
	return nil
}

// ListUserOpenThreads lists all open DM threads for userID ordered by activity descending.
func (d *DirectMessageMongo) ListUserOpenThreads(ctx context.Context, userID string) ([]*model.DmThread, map[string]*model.DmThreadMemberState, error) {
	userID = strings.TrimSpace(userID)
	states, err := findMany[*model.DmThreadMemberState](ctx, d.memberColl, bson.M{
		"user_id": userID,
		"closed":  false,
	})
	if err != nil {
		return nil, nil, err
	}
	stateByThread := make(map[string]*model.DmThreadMemberState, len(states))
	threadIDs := make([]string, 0, len(states))
	for _, st := range states {
		if st == nil || st.ThreadID == "" {
			continue
		}
		stateByThread[st.ThreadID] = st
		threadIDs = append(threadIDs, st.ThreadID)
	}
	if len(threadIDs) == 0 {
		return []*model.DmThread{}, stateByThread, nil
	}
	threads, err := findMany[*model.DmThread](ctx, d.threadColl, bson.M{
		"thread_id": bson.M{"$in": threadIDs},
	})
	if err != nil {
		return nil, nil, err
	}
	slices.SortFunc(threads, func(a, b *model.DmThread) int {
		aTs := max(a.LastMsgAtMs, a.UpdatedAtMs)
		bTs := max(b.LastMsgAtMs, b.UpdatedAtMs)
		if c := cmp.Compare(bTs, aTs); c != 0 {
			return c
		}
		return cmp.Compare(a.ThreadID, b.ThreadID)
	})
	return threads, stateByThread, nil
}

// CountUnreadDmMessages counts stored rows in each thread's visible sequence interval.
// The (thread_id, seq) index serves each branch. Bound query size for large thread lists.
func (d *DirectMessageMongo) CountUnreadDmMessages(ctx context.Context, ranges []model.DmUnreadRange) (map[string]int64, error) {
	out := make(map[string]int64, len(ranges))
	for len(ranges) > 0 {
		n := min(len(ranges), 64)
		branches := make(bson.A, 0, n)
		for _, r := range ranges[:n] {
			branches = append(branches, bson.M{
				"thread_id": r.ThreadID,
				"seq":       bson.M{"$gt": r.AfterSeq, "$lte": r.ThroughSeq},
			})
		}
		ranges = ranges[n:]
		cursor, err := d.msgColl.Aggregate(ctx, mongo.Pipeline{
			{{Key: "$match", Value: bson.M{"$or": branches}}},
			{{Key: "$group", Value: bson.M{"_id": "$thread_id", "count": bson.M{"$sum": 1}}}},
		})
		if err != nil {
			return nil, errs.Wrap(err)
		}
		var rows []struct {
			ThreadID string `bson:"_id"`
			Count    int64  `bson:"count"`
		}
		if err := cursor.All(ctx, &rows); err != nil {
			return nil, errs.Wrap(err)
		}
		for _, row := range rows {
			out[row.ThreadID] = row.Count
		}
	}
	return out, nil
}

// NextDmMsgSeq atomically allocates the next monotonic message sequence number for threadID.
func (d *DirectMessageMongo) NextDmMsgSeq(ctx context.Context, threadID string) (int64, error) {
	var doc struct {
		Seq int64 `bson:"seq"`
	}
	err := d.seqColl.FindOneAndUpdate(
		ctx,
		bson.M{"_id": "dm:" + strings.TrimSpace(threadID)},
		bson.M{"$inc": bson.M{"seq": int64(1)}},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&doc)
	if err != nil {
		return 0, errs.Wrap(err)
	}
	return doc.Seq, nil
}

// FindDmMessageByClientID looks up a previously persisted message for client-side retry idempotency.
func (d *DirectMessageMongo) FindDmMessageByClientID(ctx context.Context, threadID, senderUserID, clientMsgID string) (*model.DmMessage, error) {
	clientMsgID = strings.TrimSpace(clientMsgID)
	if clientMsgID == "" {
		return nil, nil
	}
	msg, err := findOne[model.DmMessage](ctx, d.msgColl, bson.M{
		"thread_id":      strings.TrimSpace(threadID),
		"sender_user_id": strings.TrimSpace(senderUserID),
		"client_msg_id":  clientMsgID,
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, errs.Wrap(err)
	}
	return msg, nil
}

// CreateDmMessageAndTouchThread persists msg and updates thread's lastSeq, lastPreview, and lastMsgAtMs.
func (d *DirectMessageMongo) CreateDmMessageAndTouchThread(ctx context.Context, msg *model.DmMessage, preview string) (*model.DmThread, error) {
	if msg == nil {
		return nil, errs.ErrArgs.WrapMsg("dm message is nil")
	}
	if msg.Reactions == nil {
		msg.Reactions = []model.MessageReaction{}
	}
	var updated model.DmThread
	err := d.runTx(ctx, func(txCtx context.Context) error {
		if _, err := d.msgColl.InsertOne(txCtx, msg); err != nil {
			return mapMongoErr(err, "")
		}
		var row model.DmThread
		err := d.threadColl.FindOneAndUpdate(
			txCtx,
			bson.M{"thread_id": msg.ThreadID},
			bson.M{
				"$max": bson.M{
					"last_seq":       msg.Seq,
					"last_msg_at_ms": msg.CreatedAtMs,
				},
				"$set": bson.M{
					"last_preview":  preview,
					"updated_at_ms": msg.CreatedAtMs,
				},
			},
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		).Decode(&row)
		if err != nil {
			return mapMongoErr(err, "dm thread not found")
		}
		updated = row
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// ListPendingDmMessages resumes a bounded scan using the partial pending-message index.
func (d *DirectMessageMongo) ListPendingDmMessages(ctx context.Context, afterMessageID string, limit int64) ([]*model.DmMessage, error) {
	filter := bson.M{"index_pending": true}
	if afterMessageID != "" {
		filter["message_id"] = bson.M{"$gt": afterMessageID}
	}
	opts := options.Find().SetSort(bson.D{{Key: "message_id", Value: 1}}).SetLimit(min(max(limit, 1), 100))
	return findMany[*model.DmMessage](ctx, d.msgColl, filter, opts)
}

// CompleteDmIndexing is idempotent when several replicas receive the same acknowledgement.
func (d *DirectMessageMongo) CompleteDmIndexing(ctx context.Context, threadID, messageID string) (bool, error) {
	result, err := d.msgColl.UpdateOne(ctx,
		bson.M{"thread_id": threadID, "message_id": messageID, "index_pending": true},
		bson.M{"$unset": bson.M{"index_pending": "", "skip_delivery": ""}},
	)
	if err != nil {
		return false, errs.Wrap(err)
	}
	return result.ModifiedCount == 1, nil
}

// GetDmMessage loads a single DM message by (threadID, messageID).
func (d *DirectMessageMongo) GetDmMessage(ctx context.Context, threadID, messageID string) (*model.DmMessage, error) {
	msg, err := findOne[model.DmMessage](ctx, d.msgColl, bson.M{
		"thread_id":  strings.TrimSpace(threadID),
		"message_id": strings.TrimSpace(messageID),
	})
	if err != nil {
		return nil, mapMongoErr(err, "dm message not found")
	}
	return msg, nil
}

// ListDmMessages loads up to limit messages before beforeSeq (when > 0) ordered chronologically (ascending seq).
func (d *DirectMessageMongo) ListDmMessages(ctx context.Context, threadID string, beforeSeq int64, limit int64) ([]*model.DmMessage, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	filter := bson.M{"thread_id": strings.TrimSpace(threadID)}
	if beforeSeq > 0 {
		filter["seq"] = bson.M{"$lt": beforeSeq}
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "seq", Value: -1}}).
		SetLimit(limit + 1)
	rows, err := findMany[*model.DmMessage](ctx, d.msgColl, filter, opts)
	if err != nil {
		return nil, false, err
	}
	hasMore := int64(len(rows)) > limit
	if hasMore {
		rows = rows[:limit]
	}
	slices.Reverse(rows)
	return rows, hasMore, nil
}

// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"

	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func TestDmIndexCompletion(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("acknowledge_pending_message", func(mt *mtest.T) {
		dm := &DirectMessageMongo{msgColl: mt.DB.Collection(dmMessageCollectionName)}
		for _, n := range []int32{1, 0} {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: n}, bson.E{Key: "nModified", Value: n}))
			claimed, err := dm.CompleteDmIndexing(context.Background(), "thread", "message")
			if err != nil || claimed != (n == 1) {
				mt.Fatalf("modified=%d, claimed=%v, err=%v", n, claimed, err)
			}
			update := mt.GetStartedEvent().Command.Lookup("updates", "0").Document()
			filter := update.Lookup("q").Document()
			if filter.Lookup("thread_id").StringValue() != "thread" || filter.Lookup("message_id").StringValue() != "message" ||
				!filter.Lookup("index_pending").Boolean() || update.Lookup("u", "$unset", "index_pending").Type == 0 ||
				update.Lookup("u", "$unset", "skip_delivery").Type == 0 {
				mt.Fatalf("unexpected claim: %s", update)
			}
		}
	})
	mt.Run("pending_page", func(mt *mtest.T) {
		dm := &DirectMessageMongo{msgColl: mt.DB.Collection(dmMessageCollectionName)}
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.dm_message", mtest.FirstBatch, bson.D{
			{Key: "message_id", Value: "m2"}, {Key: "index_pending", Value: true},
		}))
		rows, err := dm.ListPendingDmMessages(context.Background(), "m1", 32)
		if err != nil || len(rows) != 1 || rows[0].MessageID != "m2" || !rows[0].IndexPending {
			mt.Fatalf("pending page: %+v, %v", rows, err)
		}
		cmd := mt.GetStartedEvent().Command
		if !cmd.Lookup("filter", "index_pending").Boolean() || cmd.Lookup("filter", "message_id", "$gt").StringValue() != "m1" ||
			cmd.Lookup("limit").AsInt64() != 32 || cmd.Lookup("sort", "message_id").AsInt64() != 1 {
			mt.Fatalf("expected bounded pending scan: %s", cmd)
		}
	})
	mt.Run("batch_unread_by_committed_rows", func(mt *mtest.T) {
		dm := &DirectMessageMongo{msgColl: mt.DB.Collection(dmMessageCollectionName)}
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.dm_message", mtest.FirstBatch,
			bson.D{{Key: "_id", Value: "one"}, {Key: "count", Value: int64(2)}},
		))
		counts, err := dm.CountUnreadDmMessages(context.Background(), []model.DmUnreadRange{
			{ThreadID: "one", AfterSeq: 2, ThroughSeq: 8},
			{ThreadID: "two", AfterSeq: 9, ThroughSeq: 10},
		})
		if err != nil || counts["one"] != 2 || counts["two"] != 0 {
			mt.Fatalf("committed counts: %+v, %v", counts, err)
		}
		pipeline := mt.GetStartedEvent().Command.Lookup("pipeline").Array()
		match := pipeline.Lookup("0", "$match", "$or").Array()
		if match.Lookup("0", "thread_id").StringValue() != "one" || match.Lookup("1", "thread_id").StringValue() != "two" ||
			match.Lookup("0", "seq", "$gt").AsInt64() != 2 || match.Lookup("0", "seq", "$lte").AsInt64() != 8 ||
			pipeline.Lookup("1", "$group", "_id").StringValue() != "$thread_id" ||
			pipeline.Lookup("1", "$group", "count", "$sum").AsInt64() != 1 {
			mt.Fatalf("unexpected unread aggregation: %s", pipeline)
		}
	})
	mt.Run("merge_visibility_and_read_cursors", func(mt *mtest.T) {
		dm := &DirectMessageMongo{memberColl: mt.DB.Collection(dmThreadMemberCollectionName)}
		for _, fromMessage := range []bool{true, false} {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "value", Value: bson.D{
				{Key: "visibility_seq", Value: int64(3)}, {Key: "last_read_seq", Value: int64(2)}, {Key: "closed", Value: true},
			}}))
			state := &model.DmThreadMemberState{ThreadID: "thread", UserID: "bob", PeerUserID: "alice", VisibilitySeq: 1, FromMessage: fromMessage}
			if err := dm.UpsertMemberState(context.Background(), state); err != nil || !state.Closed || state.LastReadSeq != 2 || state.VisibilitySeq != 3 {
				mt.Fatalf("expected post-update member state, got %+v, %v", state, err)
			}
			cmd := mt.GetStartedEvent().Command
			set := cmd.Lookup("update", "0", "$set").Document()
			op := "$gte"
			if fromMessage {
				op = "$gt"
			}
			if !cmd.Lookup("upsert").Boolean() || !cmd.Lookup("new").Boolean() ||
				set.Lookup("closed", "$cond", "0", op, "0").Int64() != 1 ||
				set.Lookup("last_read_seq", "$max", "0").StringValue() != "$last_read_seq" {
				mt.Fatalf("unexpected member merge: %s", cmd)
			}
		}
	})
}

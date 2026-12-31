// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dm

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/repo/store"
)

type failingDmMemberDB struct {
	*store.MemoryDirectMessageDB
	failUser     string
	missOnce     atomic.Bool
	readers      *sync.WaitGroup
	waitMiss     bool
	failComplete atomic.Bool
	beforeUpsert func()
}

var errDmMemberWrite = errors.New("injected dm member write failure")

func (db *failingDmMemberDB) UpsertMemberState(ctx context.Context, state *model.DmThreadMemberState) error {
	if state.UserID == db.failUser {
		return errDmMemberWrite
	}
	if db.beforeUpsert != nil {
		db.beforeUpsert()
	}
	return db.MemoryDirectMessageDB.UpsertMemberState(ctx, state)
}

func (db *failingDmMemberDB) FindDmMessageByClientID(ctx context.Context, threadID, senderID, clientID string) (*model.DmMessage, error) {
	if db.missOnce.Swap(false) {
		return nil, nil // Simulate a concurrent insert between preflight and create.
	}
	msg, err := db.MemoryDirectMessageDB.FindDmMessageByClientID(ctx, threadID, senderID, clientID)
	if db.readers != nil && (msg == nil) == db.waitMiss {
		db.readers.Done()
		db.readers.Wait()
	}
	return msg, err
}

func (db *failingDmMemberDB) CompleteDmIndexing(ctx context.Context, threadID, messageID string) (bool, error) {
	if db.failComplete.Swap(false) {
		return false, errors.New("injected completion write failure")
	}
	return db.MemoryDirectMessageDB.CompleteDmIndexing(ctx, threadID, messageID)
}

type dmEventRecorder struct {
	stubPresenceRedis
	calls       atomic.Int32
	attempts    atomic.Int32
	failPublish atomic.Bool
	loseAck     atomic.Bool
	seen        sync.Map
	event       atomic.Pointer[dto.DmMessageCreatedEvent]
}

func (r *dmEventRecorder) EvalSha(_ context.Context, _ string, keys []string, args ...any) *goredis.Cmd {
	r.attempts.Add(1)
	if r.failPublish.Swap(false) {
		return goredis.NewCmdResult(nil, errors.New("injected Redis outage"))
	}
	if len(keys) >= 3 {
		if _, dupe := r.seen.LoadOrStore(keys[2], true); dupe {
			return goredis.NewCmdResult(int64(1), nil)
		}
	}
	r.calls.Add(1)
	var event dto.DmMessageCreatedEvent
	if len(args) >= 6 && args[1] == `"`+events.TypeDmMessageCreated+`"` && args[5] == `"bob"` {
		if raw, ok := args[3].(string); ok && json.Unmarshal([]byte(raw), &event) == nil {
			r.event.Store(&event)
		}
	}
	if r.loseAck.Swap(false) {
		return goredis.NewCmdResult(nil, errors.New("injected lost Redis acknowledgement"))
	}
	return goredis.NewCmdResult(int64(1), nil)
}

func dmRetryFixture(failUser string) (*failingDmMemberDB, *dmEventRecorder, Options, *dto.DmSendReq) {
	db := &failingDmMemberDB{MemoryDirectMessageDB: store.NewMemoryDirectMessageDB(), failUser: failUser}
	recorder := &dmEventRecorder{}
	opts := Options{
		DMs: db,
		Contacts: &stubDmContacts{rels: map[[2]string]*model.ContactRelation{
			{"alice", "bob"}: {SourceType: model.ContactSourcePersonalAdd},
		}},
		EventHub: events.NewHub(recorder),
	}
	req := &dto.DmSendReq{OperatorUserID: "alice", PeerUserID: "bob", ClientMsgID: "retry", Content: "first"}
	return db, recorder, opts, req
}

func TestDmRetryRepairsFirstMessage(t *testing.T) {
	for _, failedUser := range []string{"alice", "bob"} {
		t.Run(failedUser, func(t *testing.T) {
			ctx := context.Background()
			db, recorder, opts, req := dmRetryFixture(failedUser)
			if _, err := NewService(opts).Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
				t.Fatalf("initial send: %v", err)
			}
			threadID, _, _ := model.CanonicalDmThreadID("alice", "bob")
			stored, err := db.FindDmMessageByClientID(ctx, threadID, "alice", "retry")
			if err != nil || stored == nil || !stored.IndexPending || stored.Seq != 1 || recorder.calls.Load() != 0 {
				t.Fatalf("expected one stored message without publication, err=%v", err)
			}
			if _, err := NewService(opts).Send(ctx, req); !errors.Is(err, errDmMemberWrite) || recorder.calls.Load() != 0 {
				t.Fatalf("persistent index failure should remain retryable without publication: %v", err)
			}
			// A fresh service must recover from the database using the original payload.
			db.failUser = ""
			req.Content = "changed on retry"
			svc := NewService(opts)
			for i := 0; i < 2; i++ {
				resp, err := svc.Send(ctx, req)
				if err != nil || resp.Message.MessageID != stored.MessageID || resp.Message.Content != "first" {
					t.Fatalf("retry %d did not return the original message: %+v, %v", i, resp, err)
				}
			}
			for user, unread := range map[string]int64{"alice": 0, "bob": 1} {
				list, err := svc.ListThreads(ctx, &dto.ListDmThreadsReq{OperatorUserID: user})
				if err != nil || len(list.Threads) != 1 || list.Threads[0].ThreadID != threadID ||
					list.Threads[0].UnreadCount != unread || list.Threads[0].LastPreview != "first" {
					t.Errorf("unexpected threads for %s: %+v, %v", user, list, err)
				}
			}
			history, err := svc.History(ctx, &dto.DmHistoryReq{OperatorUserID: "bob", ThreadID: threadID})
			if err != nil || len(history.Messages) != 1 || history.Messages[0].MessageID != stored.MessageID {
				t.Fatalf("unexpected history: %+v, %v", history, err)
			}
			event := recorder.event.Load()
			if recorder.calls.Load() != 1 || event == nil || event.Message.MessageID != stored.MessageID ||
				event.Message.Content != "first" || event.Thread.UnreadCount != 1 {
				t.Fatalf("expected one original event for bob, got %d: %+v", recorder.calls.Load(), event)
			}
			if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
				OperatorUserID: "bob", PeerUserID: "alice", Closed: true, MarkReadSeq: &stored.Seq,
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Send(ctx, req); err != nil {
				t.Fatal(err)
			}
			peer, err := db.GetMemberState(ctx, threadID, "bob")
			if err != nil || peer == nil || !peer.Closed || peer.LastReadSeq != 1 || recorder.calls.Load() != 1 {
				t.Fatalf("completed retry changed a later close/read action or republished: %+v, %v", peer, err)
			}
		})
	}
}

func TestDmRetryConcurrentDuplicateKey(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, req := dmRetryFixture("bob")
	if _, err := NewService(opts).Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
		t.Fatal(err)
	}
	db.failUser = ""
	// Force one duplicate-key path and one normal preflight hit. Both must
	// observe the pending marker before either attempts to clear it.
	db.missOnce.Store(true)
	db.readers = &sync.WaitGroup{}
	db.readers.Add(2)
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			resp, err := NewService(opts).Send(ctx, req)
			if err == nil && resp.Message.Seq != 1 {
				err = errors.New("retry returned a new sequence")
			}
			results <- err
		}()
	}
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	threadID, _, _ := model.CanonicalDmThreadID("alice", "bob")
	rows, _, err := db.ListDmMessages(ctx, threadID, 0, 10)
	if err != nil || len(rows) != 1 || rows[0].IndexPending || recorder.calls.Load() != 1 {
		t.Fatalf("expected one completed message and one event, rows=%d events=%d err=%v", len(rows), recorder.calls.Load(), err)
	}
}

func TestDmRetryRespectsLaterActions(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, req := dmRetryFixture("alice")
	svc := NewService(opts)
	if _, err := svc.Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
		t.Fatal(err)
	}
	db.failUser = ""
	read := int64(1)
	if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "bob", PeerUserID: "alice", Closed: true, MarkReadSeq: &read,
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := svc.Send(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := db.GetMemberState(ctx, resp.Thread.ThreadID, "bob")
	if err != nil || !peer.Closed || peer.LastReadSeq != 1 || recorder.calls.Load() != 0 {
		t.Fatalf("repair overrode an explicit close at the same sequence: %+v, %v", peer, err)
	}
	req.ClientMsgID = "next"
	if _, err := svc.Send(ctx, req); err != nil {
		t.Fatal(err)
	}
	peer, err = db.GetMemberState(ctx, resp.Thread.ThreadID, "bob")
	if err != nil || peer.Closed || peer.LastReadSeq != 1 || recorder.calls.Load() != 1 {
		t.Fatalf("new message should reopen the thread without losing read state: %+v, %v", peer, err)
	}
}

func TestDmRetryDoesNotReadLaterReply(t *testing.T) {
	ctx := context.Background()
	db, _, opts, req := dmRetryFixture("alice")
	svc := NewService(opts)
	if _, err := svc.Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
		t.Fatal(err)
	}
	db.failUser = ""
	if _, err := svc.Send(ctx, &dto.DmSendReq{OperatorUserID: "bob", PeerUserID: "alice", Content: "reply"}); err != nil {
		t.Fatal(err)
	}
	resp, err := svc.Send(ctx, req)
	if err != nil || resp.Thread.LastPreview != "reply" || resp.Thread.LastReadSeq != 1 || resp.Thread.UnreadCount != 1 {
		t.Fatalf("old send must leave the later reply unread: %+v, %v", resp, err)
	}
	peer, err := db.GetMemberState(ctx, resp.Thread.ThreadID, "bob")
	if err != nil || peer.LastReadSeq != 2 {
		t.Fatalf("old send rolled back the peer read cursor: %+v, %v", peer, err)
	}
}

func TestDmRetryLegacyMessage(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, req := dmRetryFixture("")
	th, err := db.EnsureThread(ctx, "alice", "bob", 1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.CreateDmMessageAndTouchThread(ctx, &model.DmMessage{
		ThreadID: th.ThreadID, MessageID: "legacy", Seq: 1, SenderUserID: "alice",
		ClientMsgID: req.ClientMsgID, CreatedAtMs: 2,
	}, "first")
	if err != nil {
		t.Fatal(err)
	}
	resp, err := NewService(opts).Send(ctx, req)
	if err != nil || resp.Message.MessageID != "legacy" || resp.Thread.LastReadSeq != 1 || recorder.calls.Load() != 0 {
		t.Fatalf("legacy retry republished or lost message: %+v, %v", resp, err)
	}
	peer, err := db.GetMemberState(ctx, th.ThreadID, "bob")
	if err != nil || peer == nil || peer.Closed || peer.LastReadSeq != 0 {
		t.Fatalf("missing legacy peer index was not repaired: %+v, %v", peer, err)
	}
}

func TestDmRetryLegacySenderCursor(t *testing.T) {
	for _, tc := range []struct {
		name              string
		closeDuringRepair bool
	}{
		{"already_open", false},
		{"concurrent_close_and_later_reply", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db, recorder, opts, req := dmRetryFixture("")
			svc := NewService(opts)
			opened, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{OperatorUserID: "alice", PeerUserID: "bob"})
			if err != nil {
				t.Fatal(err)
			}
			threadID := opened.Thread.ThreadID
			want, err := db.GetMemberState(ctx, threadID, "alice")
			if err != nil || want == nil || want.LastReadSeq != 0 {
				t.Fatalf("expected an empty open thread: %+v, %v", want, err)
			}
			// Old versions committed the message without a marker before updating Alice's existing row.
			msg := &model.DmMessage{ThreadID: threadID, MessageID: "legacy", Seq: 1, SenderUserID: "alice",
				ClientMsgID: req.ClientMsgID, CreatedAtMs: want.UpdatedAtMs + 1000}
			if _, err := db.CreateDmMessageAndTouchThread(ctx, msg, "first"); err != nil {
				t.Fatal(err)
			}
			var unread int64
			if tc.closeDuringRepair {
				unread = 1
				if _, err := db.CreateDmMessageAndTouchThread(ctx, &model.DmMessage{
					ThreadID: threadID, MessageID: "reply", Seq: 2, SenderUserID: "bob", CreatedAtMs: msg.CreatedAtMs + 1,
				}, "reply"); err != nil {
					t.Fatal(err)
				}
				// Interleave a legacy close, which also has no visibility sequence.
				db.beforeUpsert = func() {
					db.beforeUpsert = nil
					want.Closed = true
					want.UpdatedAtMs++
					if err := db.MemoryDirectMessageDB.UpsertMemberState(ctx, want); err != nil {
						t.Fatal(err)
					}
				}
			}
			peer := &model.DmThreadMemberState{ThreadID: threadID, UserID: "bob", PeerUserID: "alice",
				Closed: true, LastReadSeq: 1, UpdatedAtMs: msg.CreatedAtMs}
			if err := db.MemoryDirectMessageDB.UpsertMemberState(ctx, peer); err != nil {
				t.Fatal(err)
			}
			resp, err := svc.Send(ctx, req)
			if err != nil || resp.Thread.LastReadSeq != 1 || resp.Thread.UnreadCount != unread || recorder.calls.Load() != 0 {
				t.Fatalf("expected only the sender's own message marked read without publication: %+v, %v", resp, err)
			}
			want.LastReadSeq = 1
			got, err := db.GetMemberState(ctx, threadID, "alice")
			if err != nil || got == nil || *got != *want || db.beforeUpsert != nil {
				t.Fatalf("unexpected sender state: %+v, want %+v, %v", got, want, err)
			}
			other, err := db.GetMemberState(ctx, threadID, "bob")
			if err != nil || other == nil || *other != *peer {
				t.Fatalf("repair changed the peer's row: %+v, %v", other, err)
			}
		})
	}
}

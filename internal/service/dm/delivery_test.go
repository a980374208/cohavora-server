// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dm

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func TestDmUnreadCountsCommittedMessages(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, req := dmRetryFixture("")
	db.waitMiss = true
	db.readers = &sync.WaitGroup{}
	db.readers.Add(2)
	// Both preflights miss and allocate a sequence before the unique key resolves the race.
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			_, err := NewService(opts).Send(ctx, req)
			results <- err
		}()
	}
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	db.readers = nil
	svc := NewService(opts)
	req.ClientMsgID = "next"
	req.Content = "second"
	second, err := svc.Send(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if event := recorder.event.Load(); event == nil || event.Thread.UnreadCount != 2 || recorder.calls.Load() != 2 {
		t.Errorf("expected two events and two unread messages, last=%+v events=%d", event, recorder.calls.Load())
	}
	list, err := svc.ListThreads(ctx, &dto.ListDmThreadsReq{OperatorUserID: "bob"})
	if err != nil || len(list.Threads) != 1 || list.Threads[0].UnreadCount != 2 {
		t.Errorf("unread count included an uncommitted sequence: %+v, %v", list, err)
	}
	// A historic cursor may point to a hole. Count actual rows, retaining the cursor.
	read := int64(1)
	opened, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "bob", PeerUserID: "alice", MarkReadSeq: &read,
	})
	if err != nil || opened.Thread.LastReadSeq != read || opened.Thread.LastSeq != second.Message.Seq {
		t.Fatalf("unexpected cursor: %+v, %v", opened, err)
	}
	rows, _, err := db.ListDmMessages(ctx, second.Thread.ThreadID, 0, 10)
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected two committed messages, got %d: %v", len(rows), err)
	}
	want := int64(1)
	if rows[0].Seq > read {
		want++
	}
	if opened.Thread.UnreadCount != want {
		t.Errorf("open unread=%d, want %d", opened.Thread.UnreadCount, want)
	}
}

func TestDmDeliveryRetainsPendingUntilAcknowledged(t *testing.T) {
	for _, failure := range []string{"before_publish", "lost_ack", "completion_write"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			db, recorder, opts, req := dmRetryFixture("")
			recorder.failPublish.Store(failure == "before_publish")
			recorder.loseAck.Store(failure == "lost_ack")
			db.failComplete.Store(failure == "completion_write")
			resp, err := NewService(opts).Send(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			rows, _, err := db.ListDmMessages(ctx, resp.Thread.ThreadID, 0, 10)
			if err != nil || len(rows) != 1 || !rows[0].IndexPending || recorder.attempts.Load() != 1 {
				t.Fatalf("pending marker must survive %s: rows=%d attempts=%d err=%v", failure, len(rows), recorder.attempts.Load(), err)
			}
			if _, err := NewService(opts).Send(ctx, req); err != nil {
				t.Fatal(err)
			}
			stored, err := db.GetDmMessage(ctx, rows[0].ThreadID, rows[0].MessageID)
			if err != nil || stored.IndexPending || recorder.calls.Load() != 1 || recorder.attempts.Load() != 2 {
				t.Fatalf("retry should complete once, attempts=%d events=%d err=%v", recorder.attempts.Load(), recorder.calls.Load(), err)
			}
		})
	}
}

type observingDeliveryDB struct {
	*failingDmMemberDB
	completed chan struct{}
}

func (db *observingDeliveryDB) CompleteDmIndexing(ctx context.Context, threadID, messageID string) (bool, error) {
	done, err := db.failingDmMemberDB.CompleteDmIndexing(ctx, threadID, messageID)
	if done {
		close(db.completed)
	}
	return done, err
}

func TestDmDeliveryRestartsWithoutClientRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, recorder, opts, req := dmRetryFixture("")
	req.ClientMsgID = ""
	recorder.loseAck.Store(true)
	resp, err := NewService(opts).Send(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	observer := &observingDeliveryDB{failingDmMemberDB: db, completed: make(chan struct{})}
	opts.DMs = observer
	service := NewService(opts)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		service.RunPendingDeliveries(ctx)
	}()
	select {
	case <-observer.completed:
	case <-ctx.Done():
		t.Fatal("startup did not resume pending delivery")
	}
	// A second run on this service cannot start another scan.
	service.RunPendingDeliveries(ctx)
	if ctx.Err() != nil {
		t.Fatal("second delivery loop blocked")
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop after cancellation")
	}
	row, err := db.GetDmMessage(context.Background(), resp.Thread.ThreadID, resp.Message.MessageID)
	if err != nil || row.IndexPending || recorder.calls.Load() != 1 || recorder.attempts.Load() != 2 {
		t.Fatalf("expected one durable event, two attempts: row=%+v, err=%v", row, err)
	}
}

func TestDmDeliveryFailedPageDoesNotStarveLaterRows(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, _ := dmRetryFixture("")
	now := time.Now().UnixMilli()
	for i := 0; i <= dmDeliveryPageSize; i++ {
		sender := "stranger"
		if i == dmDeliveryPageSize {
			sender = "alice"
		}
		th, err := db.EnsureThread(ctx, sender, "bob", now)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.CreateDmMessageAndTouchThread(ctx, &model.DmMessage{
			ThreadID: th.ThreadID, MessageID: fmt.Sprintf("m%03d", i), SenderUserID: sender,
			Seq: th.LastSeq + 1, IndexPending: true, CreatedAtMs: now,
		}, "pending"); err != nil {
			t.Fatal(err)
		}
	}
	svc := NewService(opts)
	next, failed := svc.resumeDeliveryPage(ctx, "")
	if next == "" || !failed || recorder.calls.Load() != 0 {
		t.Fatalf("privacy failures must remain pending and advance the cursor: %q, %t", next, failed)
	}
	next, failed = svc.resumeDeliveryPage(ctx, next)
	if next != "" || failed || recorder.calls.Load() != 1 {
		t.Fatalf("expected recovery of the second page: %q, %t", next, failed)
	}
	rows, err := db.ListPendingDmMessages(ctx, "", 100)
	if err != nil || len(rows) != dmDeliveryPageSize {
		t.Fatalf("wrong pending count after recovery: %d, %v", len(rows), err)
	}
}

func TestDmDeliveryExpiredAndStaleRows(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, _ := dmRetryFixture("")
	created := time.Now().Add(-events.InboxTTL - time.Second).UnixMilli()
	th, err := db.EnsureThread(ctx, "alice", "bob", created)
	if err != nil {
		t.Fatal(err)
	}
	msg := &model.DmMessage{ThreadID: th.ThreadID, SenderUserID: "alice", MessageID: "expired",
		Seq: 1, IndexPending: true, CreatedAtMs: created}
	if _, err := db.CreateDmMessageAndTouchThread(ctx, msg, "old"); err != nil {
		t.Fatal(err)
	}
	svc := NewService(opts)
	if _, failed := svc.resumeDeliveryPage(ctx, ""); failed {
		t.Fatal("failed to retire an expired notification")
	}
	if err := svc.resumeDelivery(ctx, msg); err != nil {
		t.Fatal(err)
	}
	msg.MessageID = "removed"
	msg.CreatedAtMs = time.Now().UnixMilli()
	if err := svc.resumeDelivery(ctx, msg); err != nil {
		t.Fatal(err)
	}
	pending, err := db.ListPendingDmMessages(ctx, "", 100)
	if err != nil || len(pending) != 0 || recorder.attempts.Load() != 0 {
		t.Fatalf("expired or deleted message was delivered: %v", err)
	}
}

func TestDmDeliveryOfflineRetryRepairsClosedThread(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, req := dmRetryFixture("")
	offline := opts
	offline.EventHub = nil
	svc := NewService(offline)
	opened, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "bob", PeerUserID: "alice", Closed: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	db.failUser = "bob"
	if _, err := svc.Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
		t.Fatalf("initial index failure: %v", err)
	}
	db.failUser = ""
	if _, err := NewService(offline).Send(ctx, req); err != nil {
		t.Fatal(err)
	}
	state, err := db.GetMemberState(ctx, opened.Thread.ThreadID, "bob")
	if err != nil || state == nil || state.Closed || state.LastReadSeq != 0 {
		t.Fatalf("offline retry did not reopen Bob's thread: %+v, %v", state, err)
	}
	rows, err := db.ListPendingDmMessages(ctx, "", 10)
	if err != nil || len(rows) != 0 {
		t.Fatalf("offline send left pending work: %+v, %v", rows, err)
	}
	if _, err := NewService(opts).Send(ctx, req); err != nil || recorder.attempts.Load() != 0 {
		t.Fatalf("online retry pushed an old offline message: %v", err)
	}

	// A worker with a hub must respect the original offline send intent too.
	req.ClientMsgID = "offline-on-restart"
	db.failUser = "bob"
	if _, err := svc.Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
		t.Fatal(err)
	}
	db.failUser = ""
	if _, failed := NewService(opts).resumeDeliveryPage(ctx, ""); failed || recorder.attempts.Load() != 0 {
		t.Fatal("online worker must only repair indexes for an offline send")
	}
	rows, err = db.ListPendingDmMessages(ctx, "", 10)
	if err != nil || len(rows) != 0 {
		t.Fatalf("online recovery left offline work: %+v, %v", rows, err)
	}
}

func TestDmDeliverySequenceWithinPageAndStableCursor(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, _ := dmRetryFixture("")
	now := time.Now().UnixMilli()
	th, err := db.EnsureThread(ctx, "alice", "bob", now)
	if err != nil {
		t.Fatal(err)
	}
	// IDs sort opposite to message sequence. Seq 1 belongs to the next page.
	const total = dmDeliveryPageSize + 1
	for seq := 1; seq <= total; seq++ {
		msg := &model.DmMessage{
			ThreadID: th.ThreadID, SenderUserID: "alice", MessageID: fmt.Sprintf("m%03d", total+1-seq),
			Seq: int64(seq), IndexPending: true, CreatedAtMs: now,
		}
		if _, err := db.CreateDmMessageAndTouchThread(ctx, msg, "pending"); err != nil {
			t.Fatal(err)
		}
	}
	svc := NewService(opts)
	next, failed := svc.resumeDeliveryPage(ctx, "")
	event := recorder.event.Load()
	if failed || next != fmt.Sprintf("m%03d", dmDeliveryPageSize) || recorder.calls.Load() != dmDeliveryPageSize ||
		event == nil || event.Message.Seq != total {
		t.Fatalf("first page must end at the highest message sequence but advance by ID: %q, %+v", next, event)
	}
	next, failed = svc.resumeDeliveryPage(ctx, next)
	event = recorder.event.Load()
	if failed || next != "" || recorder.calls.Load() != total || event == nil || event.Message.Seq != 1 || event.Thread.LastSeq != total {
		t.Fatalf("later page must retain the message's original sequence and current thread: %q, %+v", next, event)
	}
}

type interleavedDeliveryDB struct {
	*failingDmMemberDB
	afterThread func()
	afterCount  func()
}

func (db *interleavedDeliveryDB) GetThread(ctx context.Context, threadID string) (*model.DmThread, error) {
	th, err := db.failingDmMemberDB.GetThread(ctx, threadID)
	if hook := db.afterThread; hook != nil {
		db.afterThread = nil
		hook()
	}
	return th, err
}

func (db *interleavedDeliveryDB) CountUnreadDmMessages(ctx context.Context, ranges []model.DmUnreadRange) (map[string]int64, error) {
	counts, err := db.failingDmMemberDB.CountUnreadDmMessages(ctx, ranges)
	if hook := db.afterCount; hook != nil {
		db.afterCount = nil
		hook()
	}
	return counts, err
}

func TestDmDeliveryInterleavedReply(t *testing.T) {
	ctx := context.Background()
	db, recorder, opts, req := dmRetryFixture("alice")
	if _, err := NewService(opts).Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
		t.Fatal(err)
	}
	db.failUser = ""
	interleave := &interleavedDeliveryDB{failingDmMemberDB: db}
	interleave.afterThread = func() {
		if _, err := NewService(opts).Send(ctx, &dto.DmSendReq{
			OperatorUserID: "bob", PeerUserID: "alice", Content: "reply",
		}); err != nil {
			t.Fatal(err)
		}
	}
	opts.DMs = interleave
	if _, failed := NewService(opts).resumeDeliveryPage(ctx, ""); failed {
		t.Fatal("recovery failed")
	}
	event := recorder.event.Load()
	if event == nil || event.Message.Seq != 1 || event.Thread.LastSeq != 2 || event.Thread.LastReadSeq != 2 ||
		event.Thread.UnreadCount != 0 || event.Thread.LastPreview != "reply" {
		t.Fatalf("recovery mixed a stale thread with the new read cursor: %+v", event)
	}
}

func TestDmDeliveryRechecksBeforePublish(t *testing.T) {
	for _, action := range []string{"close", "ack", "close_and_ack"} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			db, recorder, opts, req := dmRetryFixture("alice")
			if _, err := NewService(opts).Send(ctx, req); !errors.Is(err, errDmMemberWrite) {
				t.Fatal(err)
			}
			db.failUser = ""
			pending, err := db.ListPendingDmMessages(ctx, "", 1)
			if err != nil || len(pending) != 1 {
				t.Fatal("missing pending message")
			}
			msg := pending[0]
			interleave := &interleavedDeliveryDB{failingDmMemberDB: db}
			interleave.afterCount = func() {
				if action != "ack" {
					if _, err := NewService(opts).OpenThread(ctx, &dto.OpenDmThreadReq{
						OperatorUserID: "bob", PeerUserID: "alice", Closed: true,
					}); err != nil {
						t.Fatal(err)
					}
				}
				if action != "close" {
					if _, err := db.CompleteDmIndexing(ctx, msg.ThreadID, msg.MessageID); err != nil {
						t.Fatal(err)
					}
				}
			}
			opts.DMs = interleave
			if err := NewService(opts).resumeDelivery(ctx, msg); err != nil {
				t.Fatal(err)
			}
			if interleave.afterCount != nil || recorder.attempts.Load() != 0 {
				t.Fatalf("stale delivery after %s: attempts=%d", action, recorder.attempts.Load())
			}
		})
	}
}

// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

var _ repo.DirectMessageDB = (*MemoryDirectMessageDB)(nil)

// MemoryDirectMessageDB is a concurrency-safe in-memory implementation of repo.DirectMessageDB.
type MemoryDirectMessageDB struct {
	mu       sync.RWMutex
	threads  map[string]*model.DmThread
	members  map[string]map[string]*model.DmThreadMemberState // threadID -> userID -> state
	seqs     map[string]int64
	messages map[string][]*model.DmMessage
	pending  map[string]*model.DmMessage // Shares the committed message with messages.
}

// NewMemoryDirectMessageDB constructs an empty MemoryDirectMessageDB.
func NewMemoryDirectMessageDB() *MemoryDirectMessageDB {
	return &MemoryDirectMessageDB{
		threads:  make(map[string]*model.DmThread),
		members:  make(map[string]map[string]*model.DmThreadMemberState),
		seqs:     make(map[string]int64),
		messages: make(map[string][]*model.DmMessage),
		pending:  make(map[string]*model.DmMessage),
	}
}

func cloneDmThread(t *model.DmThread) *model.DmThread {
	if t == nil {
		return nil
	}
	cp := *t
	cp.UserIDs = append([]string(nil), t.UserIDs...)
	return &cp
}

func cloneDmMessage(m *model.DmMessage) *model.DmMessage {
	if m == nil {
		return nil
	}
	cp := *m
	cp.Reactions = make([]model.MessageReaction, len(m.Reactions))
	for i, r := range m.Reactions {
		cp.Reactions[i] = model.MessageReaction{
			Emoji:   r.Emoji,
			UserIDs: append([]string(nil), r.UserIDs...),
		}
	}
	return &cp
}

func (m *MemoryDirectMessageDB) GetThread(_ context.Context, threadID string) (*model.DmThread, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	th, ok := m.threads[strings.TrimSpace(threadID)]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("dm thread not found")
	}
	return cloneDmThread(th), nil
}

func (m *MemoryDirectMessageDB) EnsureThread(_ context.Context, userAID, userBID string, nowMs int64) (*model.DmThread, error) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	threadID, lowID, highID := model.CanonicalDmThreadID(userAID, userBID)
	if lowID == "" || highID == "" || lowID == highID {
		return nil, errs.ErrArgs.WrapMsg("two distinct user IDs are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.threads[threadID]; ok {
		return cloneDmThread(existing), nil
	}
	th := &model.DmThread{
		ThreadID:    threadID,
		UserIDs:     []string{lowID, highID},
		CreatedAtMs: nowMs,
		UpdatedAtMs: nowMs,
	}
	m.threads[threadID] = th
	return cloneDmThread(th), nil
}

func (m *MemoryDirectMessageDB) GetMemberState(_ context.Context, threadID, userID string) (*model.DmThreadMemberState, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tm := m.members[strings.TrimSpace(threadID)]
	if tm == nil {
		return nil, nil
	}
	st := tm[strings.TrimSpace(userID)]
	if st == nil {
		return nil, nil
	}
	cp := *st
	return &cp, nil
}

func (m *MemoryDirectMessageDB) UpsertMemberState(_ context.Context, state *model.DmThreadMemberState) error {
	if state == nil {
		return errs.ErrArgs.WrapMsg("member state is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.members[state.ThreadID] == nil {
		m.members[state.ThreadID] = make(map[string]*model.DmThreadMemberState)
	}
	cp := *state
	if cp.UpdatedAtMs <= 0 {
		cp.UpdatedAtMs = time.Now().UnixMilli()
	}
	if prev := m.members[state.ThreadID][state.UserID]; prev != nil {
		cp.LastReadSeq = max(cp.LastReadSeq, prev.LastReadSeq)
		cp.UpdatedAtMs = max(cp.UpdatedAtMs, prev.UpdatedAtMs)
		if cp.VisibilitySeq < prev.VisibilitySeq || (cp.FromMessage && cp.VisibilitySeq == prev.VisibilitySeq) {
			cp.VisibilitySeq = prev.VisibilitySeq
			cp.Closed = prev.Closed
		}
	}
	cp.FromMessage = false
	m.members[state.ThreadID][state.UserID] = &cp
	*state = cp
	return nil
}

func (m *MemoryDirectMessageDB) ListUserOpenThreads(_ context.Context, userID string) ([]*model.DmThread, map[string]*model.DmThreadMemberState, error) {
	userID = strings.TrimSpace(userID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	states := make(map[string]*model.DmThreadMemberState)
	var threads []*model.DmThread
	for tid, tm := range m.members {
		st := tm[userID]
		if st == nil || st.Closed {
			continue
		}
		cp := *st
		states[tid] = &cp
		if th := m.threads[tid]; th != nil {
			threads = append(threads, cloneDmThread(th))
		}
	}
	slices.SortFunc(threads, func(a, b *model.DmThread) int {
		aTs := max(a.LastMsgAtMs, a.UpdatedAtMs)
		bTs := max(b.LastMsgAtMs, b.UpdatedAtMs)
		if c := cmp.Compare(bTs, aTs); c != 0 {
			return c
		}
		return cmp.Compare(a.ThreadID, b.ThreadID)
	})
	return threads, states, nil
}

func (m *MemoryDirectMessageDB) CountUnreadDmMessages(ctx context.Context, ranges []model.DmUnreadRange) (map[string]int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]int64, len(ranges))
	for _, r := range ranges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, msg := range m.messages[r.ThreadID] {
			if msg.Seq > r.AfterSeq && msg.Seq <= r.ThroughSeq {
				out[r.ThreadID]++
			}
		}
	}
	return out, nil
}

func (m *MemoryDirectMessageDB) NextDmMsgSeq(_ context.Context, threadID string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tid := strings.TrimSpace(threadID)
	m.seqs[tid]++
	return m.seqs[tid], nil
}

func (m *MemoryDirectMessageDB) FindDmMessageByClientID(_ context.Context, threadID, senderUserID, clientMsgID string) (*model.DmMessage, error) {
	clientMsgID = strings.TrimSpace(clientMsgID)
	if clientMsgID == "" {
		return nil, nil
	}
	senderUserID = strings.TrimSpace(senderUserID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, msg := range m.messages[strings.TrimSpace(threadID)] {
		if msg.SenderUserID == senderUserID && msg.ClientMsgID == clientMsgID {
			return cloneDmMessage(msg), nil
		}
	}
	return nil, nil
}

func (m *MemoryDirectMessageDB) CreateDmMessageAndTouchThread(_ context.Context, msg *model.DmMessage, preview string) (*model.DmThread, error) {
	if msg == nil {
		return nil, errs.ErrArgs.WrapMsg("dm message is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	th, ok := m.threads[msg.ThreadID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("dm thread not found")
	}
	if cid := strings.TrimSpace(msg.ClientMsgID); cid != "" {
		for _, existing := range m.messages[msg.ThreadID] {
			if existing.SenderUserID == msg.SenderUserID && existing.ClientMsgID == cid {
				return nil, errs.ErrDuplicateKey.WrapMsg("duplicate clientMsgId")
			}
		}
	}
	stored := cloneDmMessage(msg)
	m.messages[msg.ThreadID] = append(m.messages[msg.ThreadID], stored)
	if stored.IndexPending {
		m.pending[stored.MessageID] = stored
	}
	if msg.Seq > th.LastSeq {
		th.LastSeq = msg.Seq
	}
	if msg.CreatedAtMs > th.LastMsgAtMs {
		th.LastMsgAtMs = msg.CreatedAtMs
	}
	th.LastPreview = preview
	th.UpdatedAtMs = msg.CreatedAtMs
	return cloneDmThread(th), nil
}

func (m *MemoryDirectMessageDB) ListPendingDmMessages(ctx context.Context, afterMessageID string, limit int64) ([]*model.DmMessage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	limit = min(max(limit, 1), 100)
	ids := make([]string, 0, limit+1)
	for id := range m.pending {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if id <= afterMessageID {
			continue
		}
		i, _ := slices.BinarySearch(ids, id)
		if int64(i) < limit {
			ids = slices.Insert(ids, i, id)
			if int64(len(ids)) > limit {
				ids = ids[:limit]
			}
		}
	}
	out := make([]*model.DmMessage, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneDmMessage(m.pending[id]))
	}
	return out, nil
}

func (m *MemoryDirectMessageDB) CompleteDmIndexing(_ context.Context, threadID, messageID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if msg := m.pending[messageID]; msg != nil && msg.ThreadID == threadID {
		msg.IndexPending = false
		msg.SkipDelivery = false
		delete(m.pending, messageID)
		return true, nil
	}
	return false, nil
}

func (m *MemoryDirectMessageDB) GetDmMessage(_ context.Context, threadID, messageID string) (*model.DmMessage, error) {
	messageID = strings.TrimSpace(messageID)
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, msg := range m.messages[strings.TrimSpace(threadID)] {
		if msg.MessageID == messageID {
			return cloneDmMessage(msg), nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("dm message not found")
}

func (m *MemoryDirectMessageDB) ListDmMessages(_ context.Context, threadID string, beforeSeq int64, limit int64) ([]*model.DmMessage, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var filtered []*model.DmMessage
	for _, msg := range m.messages[strings.TrimSpace(threadID)] {
		if beforeSeq > 0 && msg.Seq >= beforeSeq {
			continue
		}
		filtered = append(filtered, cloneDmMessage(msg))
	}
	slices.SortFunc(filtered, func(a, b *model.DmMessage) int {
		return cmp.Compare(b.Seq, a.Seq)
	})
	hasMore := int64(len(filtered)) > limit
	if hasMore {
		filtered = filtered[:limit]
	}
	slices.Reverse(filtered)
	return filtered, hasMore, nil
}

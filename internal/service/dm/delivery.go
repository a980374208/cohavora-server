// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dm

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const dmDeliveryPageSize = 32

func expiredDmDelivery(msg *model.DmMessage) bool {
	// The Redis deduplication key is guaranteed only within the inbox window.
	return time.Since(time.UnixMilli(msg.CreatedAtMs)) >= events.InboxTTL
}

// deliveryThread checks the exact projections used for the notification after
// counting unread messages. A concurrent reply can advance both cursors while
// we were counting. Rebuild once, then defer a continuously changing thread.
func (s *Service) deliveryThread(ctx context.Context, msg *model.DmMessage, th *model.DmThread, peer *model.DmThreadMemberState, sender *model.User, online bool) (*dto.DmThreadDto, error) {
	for attempt := 0; attempt < 2; attempt++ {
		if peer.Closed || msg.SkipDelivery || expiredDmDelivery(msg) {
			return nil, nil
		}
		thread, err := s.dmThreadDTO(ctx, th, peer, msg.SenderUserID, sender, online)
		if err != nil {
			return nil, err
		}
		current, err := s.dms.GetThread(ctx, msg.ThreadID)
		if err != nil {
			return nil, err
		}
		member, err := s.dms.GetMemberState(ctx, msg.ThreadID, peer.UserID)
		if err != nil {
			return nil, err
		}
		if member == nil || current.LastSeq < msg.Seq {
			return nil, errors.New("dm delivery snapshot unavailable")
		}
		if member.Closed {
			return nil, nil
		}
		if member.LastReadSeq <= current.LastSeq && member.VisibilitySeq <= current.LastSeq &&
			member.LastReadSeq == peer.LastReadSeq && member.VisibilitySeq == peer.VisibilitySeq &&
			current.LastSeq == th.LastSeq && current.LastPreview == th.LastPreview &&
			current.LastMsgAtMs == th.LastMsgAtMs && current.IsSystem == th.IsSystem && current.SystemBadge == th.SystemBadge {
			return &thread, nil
		}
		th, peer = current, member
	}
	return nil, errors.New("dm delivery snapshot changed")
}

// deliverPending also handles a lost Redis acknowledgement or a failed Mongo
// completion write. Every attempt uses the original message ID across replicas.
func (s *Service) deliverPending(ctx context.Context, msg *model.DmMessage, th *model.DmThread, peer *model.DmThreadMemberState, users map[string]*model.User, online bool) error {
	thread, err := s.deliveryThread(ctx, msg, th, peer, users[msg.SenderUserID], online)
	if err != nil {
		return err
	}
	if thread != nil {
		// Another worker may have completed or suppressed the item while we
		// were constructing the event. Redis deduplicates concurrent publishers.
		current, err := s.pendingMessage(ctx, msg)
		if err != nil || current == nil {
			return err
		}
		message := toDmMessageDTO(msg, peer.UserID, users)
		seq, err := s.eventHub.PublishDurableEventOnce(ctx, peer.UserID, events.TypeDmMessageCreated, msg.MessageID,
			dto.DmMessageCreatedEvent{DmMessageDto: message, Thread: *thread, Message: message})
		if err != nil {
			return err
		}
		if seq <= 0 {
			return errors.New("dm delivery not acknowledged")
		}
	}
	_, err = s.dms.CompleteDmIndexing(ctx, msg.ThreadID, msg.MessageID)
	return err
}

func (s *Service) pendingMessage(ctx context.Context, scanned *model.DmMessage) (*model.DmMessage, error) {
	// A queued row may already have been removed or acknowledged by another worker.
	msg, err := s.dms.GetDmMessage(ctx, scanned.ThreadID, scanned.MessageID)
	if err != nil {
		if errs.IsCode(err, errs.RecordNotFoundError) {
			return nil, nil
		}
		return nil, err
	}
	if msg == nil || !msg.IndexPending {
		return nil, nil
	}
	return msg, nil
}

func (s *Service) resumeDelivery(ctx context.Context, scanned *model.DmMessage) error {
	msg, err := s.pendingMessage(ctx, scanned)
	if err != nil || msg == nil {
		return err
	}
	th, err := s.dms.GetThread(ctx, msg.ThreadID)
	if err != nil {
		return err
	}
	if th.LastSeq < msg.Seq {
		return errors.New("dm thread summary not committed")
	}
	peerID, ok := th.PeerOf(msg.SenderUserID)
	if !ok || peerID == "" || msg.MessageID == "" {
		return errors.New("invalid pending dm")
	}
	// Do not revive a conversation after its participants lost permission.
	if err := s.checkDmPrivacyAndBlocks(ctx, msg.SenderUserID, peerID); err != nil {
		if expiredDmDelivery(msg) && errs.IsCode(err, errs.DmBlockedByPrivacyError) {
			_, err = s.dms.CompleteDmIndexing(ctx, msg.ThreadID, msg.MessageID)
		}
		return err
	}
	users, err := s.lookupUsersMap(ctx, []string{msg.SenderUserID, peerID})
	if err != nil {
		return err
	}
	if s.users != nil && (users[msg.SenderUserID] == nil || users[peerID] == nil) {
		if expiredDmDelivery(msg) {
			_, err := s.dms.CompleteDmIndexing(ctx, msg.ThreadID, msg.MessageID)
			return err
		}
		return errors.New("pending dm participant unavailable")
	}
	_, peer, err := s.indexMessage(ctx, msg, peerID, false)
	if err != nil {
		return err
	}
	online := s.lookupOnlineMap(ctx, []string{msg.SenderUserID})
	return s.deliverPending(ctx, msg, th, peer, users, online[msg.SenderUserID])
}

// resumeDeliveryPage advances past individual failures so a permanently failing
// first page cannot starve later messages. A short page starts the next pass.
func (s *Service) resumeDeliveryPage(ctx context.Context, after string) (next string, failed bool) {
	scanCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	rows, err := s.dms.ListPendingDmMessages(scanCtx, after, dmDeliveryPageSize)
	cancel()
	if err != nil {
		return after, true
	}
	// Keep pagination on the immutable message ID, even if rows disappear on
	// acknowledgement. Within a page recover each thread in sequence order.
	// Across pages, retries, replicas and live sends, consumers must use the
	// message's Seq for history order and MessageID for identity, not arrival order.
	if len(rows) == dmDeliveryPageSize {
		next = rows[len(rows)-1].MessageID
	}
	slices.SortFunc(rows, func(a, b *model.DmMessage) int {
		if c := cmp.Compare(a.ThreadID, b.ThreadID); c != 0 {
			return c
		}
		return cmp.Compare(a.Seq, b.Seq)
	})
	for _, msg := range rows {
		if ctx.Err() != nil {
			return next, true
		}
		itemCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := s.resumeDelivery(itemCtx, msg)
		cancel()
		if err != nil {
			failed = true
		}
	}
	return next, failed
}

// RunPendingDeliveries scans immediately on startup and then in bounded pages.
// Its caller owns cancellation. Different servers may safely process the same page.
func (s *Service) RunPendingDeliveries(ctx context.Context) {
	if s.eventHub == nil || !s.deliveryRunning.CompareAndSwap(false, true) {
		return
	}
	defer s.deliveryRunning.Store(false)
	timer := time.NewTimer(0)
	defer timer.Stop()
	var after string
	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		next, failed := s.resumeDeliveryPage(ctx, after)
		after = next
		if failed {
			if ctx.Err() == nil {
				s.log.Warn("DM delivery recovery deferred")
			}
			timer.Reset(backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		if after == "" {
			timer.Reset(10 * time.Second)
		} else {
			timer.Reset(100 * time.Millisecond)
		}
	}
}

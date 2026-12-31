// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"context"
	"encoding/hex"
	"errors"
	"os/exec"
	"slices"
	"strings"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestHubPublishDurableEventOnce(t *testing.T) {
	ctx := context.Background()
	lost := errors.New("reply lost after commit")
	rdb := &stubEventsRedis{evalErr: lost}
	hub := NewHub(rdb)
	const userID, eventID = "bob", "dmsg_1"
	if seq, err := hub.PublishDurableEventOnce(ctx, userID, TypeDmMessageCreated, eventID, nil); seq != 0 || !errors.Is(err, lost) {
		t.Fatalf("unconfirmed Redis result treated as success: seq=%d err=%v", seq, err)
	}
	// A cache hit in Lua returns a Redis bulk string. A retry can carry a more
	// recent thread snapshot, but must still use the same delivery identity.
	rdb.evalErr, rdb.evalReturn = nil, "41"
	seq, err := hub.PublishDurableEventOnce(ctx, userID, TypeDmMessageCreated, eventID, map[string]int{"unreadCount": 2})
	if err != nil || seq != 41 || len(rdb.evalCalls) != 2 {
		t.Fatalf("retry did not confirm original sequence: seq=%d err=%v", seq, err)
	}
	first, retry := rdb.evalCalls[0], rdb.evalCalls[1]
	if len(first.keys) != 3 || !slices.Equal(first.keys, retry.keys) || first.keys[0] != "om:evt:seq:bob" ||
		first.keys[1] != "om:evt:inbox:bob" || first.keys[2] != hub.durableEventOnceKey(userID, TypeDmMessageCreated, eventID) {
		t.Fatalf("unstable delivery keys: %q %q", first.keys, retry.keys)
	}
	if len(first.args) != 7 || first.args[0] != int64(InboxTTL.Seconds()) || first.args[1] != `"dm.message_created"` ||
		first.args[3] != "" || first.args[4] != -MaxInboxEvents-1 || first.args[5] != `"bob"` ||
		first.args[6] != UserShardPubSubChannel(UserShardIndex(userID)) || retry.args[3] != `{"unreadCount":2}` {
		t.Fatalf("incompatible durable event arguments: %#v", first.args)
	}
	for _, result := range []any{int64(0), int64(-1), "corrupt"} {
		rdb.evalReturn = result
		if seq, err := hub.PublishDurableEventOnce(ctx, userID, TypeDmMessageCreated, eventID, nil); seq != 0 || err == nil {
			t.Fatalf("accepted invalid confirmation %v", result)
		}
	}
}

func TestHubPublishDurableEventOnceIdentity(t *testing.T) {
	ctx := context.Background()
	rdb := &stubEventsRedis{}
	hub := NewHub(rdb)
	for _, id := range [][3]string{{" ", "type", "id"}, {"u", "", "id"}, {"u", "type", " "}} {
		if _, err := hub.PublishDurableEventOnce(ctx, id[0], id[1], id[2], nil); err == nil {
			t.Fatalf("accepted incomplete identity: %q", id)
		}
	}
	if _, err := NewHub(nil).PublishDurableEventOnce(ctx, "u", "type", "id", nil); err == nil {
		t.Fatal("missing Redis cannot acknowledge durable publication")
	}
	if _, err := hub.PublishDurableEventOnce(ctx, "u", "type", "id", make(chan int)); err == nil || len(rdb.evalCalls) != 0 {
		t.Fatal("invalid input reached Redis")
	}

	// The zero-value client is used only to select cluster key formatting.
	cluster := NewHub(&goredis.ClusterClient{})
	for _, h := range []*Hub{hub, cluster} {
		keys := make(map[string]bool)
		for _, id := range [][3]string{{"u", "a:b", "c"}, {"u", "a", "b:c"}, {"v", "a", "b:c"}, {"u", "a", "c"}} {
			key := h.durableEventOnceKey(id[0], id[1], id[2])
			if keys[key] {
				t.Fatalf("distinct event identities share key %q", key)
			}
			keys[key] = true
			if h == cluster {
				tag := "om:evt:{" + hex.EncodeToString([]byte(id[0])) + "}:"
				for _, k := range []string{key, h.userEventKey("seq", id[0]), h.userEventKey("inbox", id[0])} {
					if !strings.HasPrefix(k, tag) {
						t.Fatalf("cluster key outside recipient hash slot: %q", k)
					}
				}
			}
		}
	}
}

func TestHubPublishDurableEventOnceLua(t *testing.T) {
	for _, exe := range []string{"lua", "luajit"} {
		path, err := exec.LookPath(exe)
		if err != nil {
			continue
		}
		// Execute the production script against in-memory Redis commands.
		cmd := exec.Command(path, "testdata/durable_once.lua")
		cmd.Stdin = strings.NewReader(publishDurableEventOnceLua)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("Lua delivery checks failed: %v\n%s", err, output)
		}
		return
	}
	t.Skip("install lua or luajit to run the offline Redis command model")
}

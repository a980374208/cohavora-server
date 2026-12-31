// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package call

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lklivekit "github.com/livekit/protocol/livekit"
	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/infra/push"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
)

// miniRedis is an in-process RESP2 test server supporting GET/SET/DEL/EXISTS/GETDEL/WATCH/MULTI/EXEC/PUBLISH/EVAL.
type miniRedis struct {
	mu      sync.Mutex
	kv      map[string]string
	hashes  map[string]map[string]string
	ver     map[string]int64
	scripts map[string]string
	pubLog  []string
	ln      net.Listener
}

func startMiniRedis(t *testing.T) (*miniRedis, goredis.UniversalClient) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen miniRedis: %v", err)
	}
	m := &miniRedis{
		kv:      make(map[string]string),
		hashes:  make(map[string]map[string]string),
		ver:     make(map[string]int64),
		scripts: make(map[string]string),
		ln:      ln,
	}
	go m.serve()
	rdb := goredis.NewClient(&goredis.Options{
		Addr:     ln.Addr().String(),
		Protocol: 2,
	})
	t.Cleanup(func() {
		_ = rdb.Close()
		_ = ln.Close()
	})
	return m, rdb
}

func (m *miniRedis) serve() {
	for {
		conn, err := m.ln.Accept()
		if err != nil {
			return
		}
		go m.handleConn(conn)
	}
}

func (m *miniRedis) handleConn(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	watched := make(map[string]int64)
	watching := false
	inMulti := false
	var queue [][]string

	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		if inMulti && cmd != "EXEC" && cmd != "DISCARD" {
			queue = append(queue, args)
			_, _ = w.WriteString("+QUEUED\r\n")
			_ = w.Flush()
			continue
		}
		switch cmd {
		case "MULTI":
			inMulti = true
			queue = nil
			_, _ = w.WriteString("+OK\r\n")
		case "DISCARD":
			inMulti = false
			queue = nil
			watching = false
			watched = make(map[string]int64)
			_, _ = w.WriteString("+OK\r\n")
		case "UNWATCH":
			watching = false
			watched = make(map[string]int64)
			_, _ = w.WriteString("+OK\r\n")
		case "WATCH":
			m.mu.Lock()
			watching = true
			for _, k := range args[1:] {
				watched[k] = m.ver[k]
			}
			m.mu.Unlock()
			_, _ = w.WriteString("+OK\r\n")
		case "EXEC":
			inMulti = false
			m.mu.Lock()
			aborted := false
			if watching {
				for k, v := range watched {
					if m.ver[k] != v {
						aborted = true
						break
					}
				}
			}
			watching = false
			watched = make(map[string]int64)
			if aborted {
				m.mu.Unlock()
				queue = nil
				_, _ = w.WriteString("*-1\r\n")
			} else {
				var buf strings.Builder
				fmt.Fprintf(&buf, "*%d\r\n", len(queue))
				for _, q := range queue {
					buf.WriteString(m.execLocked(q))
				}
				m.mu.Unlock()
				queue = nil
				_, _ = w.WriteString(buf.String())
			}
		default:
			m.mu.Lock()
			resp := m.execLocked(args)
			m.mu.Unlock()
			_, _ = w.WriteString(resp)
		}
		_ = w.Flush()
	}
}

func (m *miniRedis) setLocked(k, v string) {
	m.kv[k] = v
	m.ver[k]++
}

func (m *miniRedis) delLocked(k string) int {
	if _, ok := m.kv[k]; ok {
		delete(m.kv, k)
		m.ver[k]++
		return 1
	}
	return 0
}

func (m *miniRedis) execLocked(args []string) string {
	cmd := strings.ToUpper(args[0])
	switch cmd {
	case "PING":
		return "+PONG\r\n"
	case "HELLO":
		return respArr(respBulk("proto"), respInt(2))
	case "CLIENT":
		return "+OK\r\n"
	case "HSET":
		if len(args) < 4 {
			return "-ERR wrong number of arguments\r\n"
		}
		if m.hashes[args[1]] == nil {
			m.hashes[args[1]] = make(map[string]string)
		}
		added := 0
		for i := 2; i+1 < len(args); i += 2 {
			if _, exists := m.hashes[args[1]][args[i]]; !exists {
				added++
			}
			m.hashes[args[1]][args[i]] = args[i+1]
		}
		return fmt.Sprintf(":%d\r\n", added)
	case "HSETNX":
		if len(args) < 4 {
			return "-ERR wrong number of arguments\r\n"
		}
		if m.hashes[args[1]] == nil {
			m.hashes[args[1]] = make(map[string]string)
		}
		if _, exists := m.hashes[args[1]][args[2]]; exists {
			return ":0\r\n"
		}
		m.hashes[args[1]][args[2]] = args[3]
		return ":1\r\n"
	case "HDEL":
		if len(args) < 3 {
			return "-ERR wrong number of arguments\r\n"
		}
		h := m.hashes[args[1]]
		if h == nil {
			return ":0\r\n"
		}
		n := 0
		for _, f := range args[2:] {
			if _, exists := h[f]; exists {
				delete(h, f)
				n++
			}
		}
		return fmt.Sprintf(":%d\r\n", n)
	case "HGETALL":
		if len(args) < 2 {
			return "-ERR wrong number of arguments\r\n"
		}
		h := m.hashes[args[1]]
		if len(h) == 0 {
			return "*0\r\n"
		}
		parts := make([]string, 0, len(h)*2)
		for k, v := range h {
			parts = append(parts, respBulk(k), respBulk(v))
		}
		return respArr(parts...)
	case "EXPIRE":
		return ":1\r\n"
	case "GET":
		if len(args) < 2 {
			return "-ERR wrong number of arguments\r\n"
		}
		v, ok := m.kv[args[1]]
		if !ok {
			return "$-1\r\n"
		}
		return respBulk(v)
	case "GETDEL":
		if len(args) < 2 {
			return "-ERR wrong number of arguments\r\n"
		}
		v, ok := m.kv[args[1]]
		if !ok {
			return "$-1\r\n"
		}
		m.delLocked(args[1])
		return respBulk(v)
	case "SET":
		if len(args) < 3 {
			return "-ERR wrong number of arguments\r\n"
		}
		nx := false
		for i := 3; i < len(args); i++ {
			if strings.EqualFold(args[i], "NX") {
				nx = true
			}
		}
		if nx {
			if _, exists := m.kv[args[1]]; exists {
				return "$-1\r\n"
			}
		}
		m.setLocked(args[1], args[2])
		return "+OK\r\n"
	case "SETNX":
		if len(args) < 3 {
			return "-ERR wrong number of arguments\r\n"
		}
		if _, exists := m.kv[args[1]]; exists {
			return ":0\r\n"
		}
		m.setLocked(args[1], args[2])
		return ":1\r\n"
	case "DEL":
		n := 0
		for _, k := range args[1:] {
			n += m.delLocked(k)
		}
		return fmt.Sprintf(":%d\r\n", n)
	case "EXISTS":
		n := 0
		for _, k := range args[1:] {
			if _, ok := m.kv[k]; ok {
				n++
			}
		}
		return fmt.Sprintf(":%d\r\n", n)
	case "PUBLISH":
		if len(args) >= 3 {
			m.pubLog = append(m.pubLog, args[1]+"|"+args[2])
		}
		return ":1\r\n"
	case "EVALSHA":
		if len(args) < 3 {
			return "-ERR wrong number of arguments\r\n"
		}
		script, ok := m.scripts[args[1]]
		if !ok {
			return "-NOSCRIPT No matching script. Please use EVAL.\r\n"
		}
		return m.evalScriptLocked(script, args[2:])
	case "EVAL":
		if len(args) < 3 {
			return "-ERR wrong number of arguments\r\n"
		}
		return m.evalScriptLocked(args[1], args[2:])
	default:
		return "+OK\r\n"
	}
}

func (m *miniRedis) evalScriptLocked(script string, rest []string) string {
	nkeys, _ := strconv.Atoi(rest[0])
	keys := rest[1 : 1+nkeys]
	argv := rest[1+nkeys:]
	switch {
	case strings.Contains(script, `redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))`):
		cur, ok := m.kv[keys[0]]
		if !ok {
			return ":0\r\n"
		}
		if argv[0] == "" || cur == argv[0] {
			return ":1\r\n"
		}
		return ":0\r\n"
	case strings.Contains(script, `redis.call("HDEL", KEYS[1], ARGV[1])`):
		h := m.hashes[keys[0]]
		raw, ok := h[argv[0]]
		if !ok {
			return ":0\r\n"
		}
		idx := strings.LastIndex(raw, "|")
		mid := ""
		parsed := false
		if idx > 0 && idx < len(raw)-1 {
			if _, perr := strconv.ParseInt(raw[idx+1:], 10, 64); perr == nil {
				mid = raw[:idx]
				parsed = true
			}
		}
		if argv[1] == "" || !parsed || mid == argv[1] {
			delete(h, argv[0])
			return ":1\r\n"
		}
		return ":0\r\n"
	case strings.Contains(script, "lock1 = KEYS[1]") && strings.Contains(script, "lock2 = KEYS[2]"):
		if _, ok := m.kv[keys[0]]; ok {
			return ":0\r\n"
		}
		if _, ok := m.kv[keys[1]]; ok {
			return ":0\r\n"
		}
		m.setLocked(keys[0], argv[0])
		m.setLocked(keys[1], argv[0])
		m.setLocked(keys[2], argv[1])
		return ":1\r\n"
	case strings.Contains(script, "calleeLock = KEYS[1]"):
		if _, ok := m.kv[keys[0]]; ok {
			return ":0\r\n"
		}
		m.setLocked(keys[0], argv[0])
		m.setLocked(keys[1], argv[1])
		return ":1\r\n"
	case strings.Contains(script, "sessKey = KEYS[1]"):
		raw, ok := m.kv[keys[0]]
		if !ok {
			return respArr(respInt(0), respBulk("not_found"))
		}
		var sess map[string]any
		_ = json.Unmarshal([]byte(raw), &sess)
		state, _ := sess["state"].(string)
		if state != argv[3] {
			return respArr(respInt(0), respBulk(state))
		}
		mode, _ := sess["mode"].(string)
		e2ee, _ := sess["e2eeRequired"].(bool)
		if mode == "meeting_invite" && e2ee {
			var key map[string]any
			if confRaw, ok := m.kv[keys[3]]; ok {
				_ = json.Unmarshal([]byte(confRaw), &key)
			}
			if argv[1] == "accepted" {
				step, _ := key["step"].(string)
				cs, _ := key["calleeSession"].(string)
				if key == nil || step != "confirmed" || cs != argv[2] || argv[2] == "" {
					return respArr(respInt(0), respBulk("key_confirmation_required"))
				}
			} else if argv[4] == "1" && key != nil {
				if cs, _ := key["calleeSession"].(string); cs != argv[2] {
					return respArr(respInt(0), respBulk("claimed_by_other_session"))
				}
			}
			m.delLocked(keys[3])
		}
		nowMs, _ := strconv.ParseInt(argv[0], 10, 64)
		expF, _ := sess["expiresAtMs"].(float64)
		callID, _ := sess["callID"].(string)
		if argv[1] == "accepted" && nowMs > int64(expF) {
			sess["state"] = "timeout"
			enc, _ := json.Marshal(sess)
			m.setLocked(keys[0], string(enc))
			if keys[1] != keys[0] && m.kv[keys[1]] == callID {
				m.delLocked(keys[1])
			}
			if m.kv[keys[2]] == callID {
				m.delLocked(keys[2])
			}
			return respArr(respInt(0), respBulk("timeout"))
		}
		sess["state"] = argv[1]
		if argv[1] == "accepted" && len(argv) > 2 && argv[2] != "" {
			sess["acceptedSessionID"] = argv[2]
		}
		enc, _ := json.Marshal(sess)
		m.setLocked(keys[0], string(enc))
		if keys[1] != keys[0] && m.kv[keys[1]] == callID {
			m.delLocked(keys[1])
		}
		if m.kv[keys[2]] == callID {
			m.delLocked(keys[2])
		}
		return respArr(respInt(1), respBulk(string(enc)))
	case strings.Contains(script, "lastTS"):
		ts, _ := strconv.ParseInt(argv[0], 10, 64)
		ev := argv[1]
		if cur, ok := m.kv[keys[0]]; ok {
			parts := strings.SplitN(cur, ":", 2)
			lastTS, _ := strconv.ParseInt(parts[0], 10, 64)
			lastEv := ""
			if len(parts) > 1 {
				lastEv = parts[1]
			}
			if ts < lastTS || (ts == lastTS && lastEv == "participant_left" && ev == "participant_joined") {
				return ":0\r\n"
			}
		}
		m.setLocked(keys[0], fmt.Sprintf("%d:%s", ts, ev))
		return ":1\r\n"
	case strings.Contains(script, "data.session.callID"):
		raw, ok := m.kv[keys[0]]
		if !ok {
			return ":0\r\n"
		}
		var data map[string]any
		if err := json.Unmarshal([]byte(raw), &data); err != nil {
			return ":0\r\n"
		}
		got := ""
		if sess, ok := data["session"].(map[string]any); ok {
			got, _ = sess["callID"].(string)
		}
		if got == "" {
			got, _ = data["callID"].(string)
		}
		if got != "" && got == argv[0] {
			m.delLocked(keys[0])
			return ":1\r\n"
		}
		return ":0\r\n"
	case strings.Contains(script, "data.session.meetingID"):
		if _, ok := m.kv[keys[0]]; !ok {
			return ":0\r\n"
		}
		if argv[0] == "" {
			m.delLocked(keys[0])
			return ":1\r\n"
		}
		var data map[string]any
		if err := json.Unmarshal([]byte(m.kv[keys[0]]), &data); err != nil {
			return ":0\r\n"
		}
		got := ""
		if sess, ok := data["session"].(map[string]any); ok {
			got, _ = sess["meetingID"].(string)
		}
		if got == "" {
			if lk, ok := data["liveKit"].(map[string]any); ok {
				got, _ = lk["meetingID"].(string)
			}
		}
		if got == argv[0] {
			m.delLocked(keys[0])
			return ":1\r\n"
		}
		return ":0\r\n"
	case len(keys) == 2 && strings.Contains(script, "redis.call(\"SET\", KEYS[2], \"1\""):
		cur, ok := m.kv[keys[0]]
		if !ok {
			return ":0\r\n"
		}
		if argv[0] == "" || cur == argv[0] {
			m.delLocked(keys[0])
			m.setLocked(keys[1], "1")
			return ":1\r\n"
		}
		return ":0\r\n"
	case strings.Contains(script, "PEXPIRE") && len(keys) == 1 && len(argv) >= 2:
		if cur, ok := m.kv[keys[0]]; ok && cur == argv[0] {
			return ":1\r\n"
		}
		return ":0\r\n"
	case strings.Contains(script, "redis.call(\"GET\", KEYS[1]) == ARGV[1]") && len(keys) == 1 && len(argv) >= 1:
		if cur, ok := m.kv[keys[0]]; ok && cur == argv[0] {
			m.delLocked(keys[0])
			return ":1\r\n"
		}
		return ":0\r\n"
	case strings.Contains(script, "cur = redis.call(\"GET\", KEYS[1])"):
		cur, ok := m.kv[keys[0]]
		if !ok {
			return ":0\r\n"
		}
		if argv[0] == "" || cur == argv[0] {
			m.delLocked(keys[0])
			return ":1\r\n"
		}
		return ":0\r\n"
	default:
		return ":1\r\n"
	}
}

func respBulk(s string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)
}

func respInt(n int64) string {
	return fmt.Sprintf(":%d\r\n", n)
}

func respArr(items ...string) string {
	return fmt.Sprintf("*%d\r\n%s", len(items), strings.Join(items, ""))
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return nil, nil
	}
	if line[0] != '*' {
		return strings.Fields(line), nil
	}
	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, errors.New("expected bulk string")
		}
		sz, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

type fakeCallMeetings struct {
	mu       sync.Mutex
	meetings map[string]*model.MeetingInfo
}

func (f *fakeCallMeetings) TakeWithError(_ context.Context, meetingID string) (*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.meetings[meetingID]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	return m, nil
}

func (f *fakeCallMeetings) TakeCatalog(ctx context.Context, meetingID string) (*model.MeetingInfo, error) {
	return f.TakeWithError(ctx, meetingID)
}

func (f *fakeCallMeetings) FindByMeetingIDs(_ context.Context, ids []string) ([]*model.MeetingInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*model.MeetingInfo
	for _, id := range ids {
		if m, ok := f.meetings[id]; ok {
			out = append(out, m)
		}
	}
	return out, nil
}

func (f *fakeCallMeetings) Update(_ context.Context, meetingID string, fields map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.meetings[meetingID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("meeting not found")
	}
	if inv, ok := fields["invitee_user_ids"].([]string); ok {
		m.InviteeUserIDs = inv
	}
	if st, ok := fields["status"].(string); ok {
		m.Status = st
	}
	if mt, ok := fields["meeting_type"].(string); ok {
		m.MeetingType = mt
	}
	if req, ok := fields["invite_key_confirmation_required"].(bool); ok {
		m.InviteKeyConfirmationRequired = req
	}
	return nil
}

type fakeCallUsers struct {
	users map[string]*model.User
}

func (f *fakeCallUsers) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	var out []*model.User
	for _, id := range userIDs {
		if u, ok := f.users[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

type fakeContacts struct {
	blocked map[string]bool
}

func (f *fakeContacts) CheckBlocked(_ context.Context, req *dto.CheckBlockedReq) (*dto.CheckBlockedResp, error) {
	return &dto.CheckBlockedResp{Blocked: f.blocked[req.OwnerUserID+":"+req.TargetUserID]}, nil
}

type fakeCallMeetingCreator struct {
	meetings        *fakeCallMeetings
	rtc             *fakeCallRTC
	createRoomCount int
	err             error
	directErr       error
	lastDirectReq   *dto.CreateDirectCallMeetingReq
}

func (f *fakeCallMeetingCreator) CreateImmediateMeeting(_ context.Context, req *dto.CreateImmediateMeetingReq) (*dto.CreateImmediateMeetingResp, error) {
	f.createRoomCount++
	if f.err != nil {
		if f.rtc != nil && f.rtc.partialCloseOnCreatorErr {
			_ = f.rtc.CloseRoom(context.Background(), "900000001")
		}
		return nil, f.err
	}
	const mid = "900000001"
	f.meetings.mu.Lock()
	f.meetings.meetings[mid] = &model.MeetingInfo{
		MeetingID:     mid,
		Title:         req.CreatorDefinedMeetingInfo.Title,
		CreatorUserID: req.CreatorUserID,
		Status:        model.MeetingStatusInProgress,
		E2EERequired:  req.E2EERequired,
	}
	f.meetings.mu.Unlock()
	return &dto.CreateImmediateMeetingResp{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated: &dto.SystemGeneratedMeetingInfo{
					MeetingID:     mid,
					CreatorUserID: req.CreatorUserID,
					Status:        model.MeetingStatusInProgress,
				},
				CreatorDefinedMeeting: req.CreatorDefinedMeetingInfo,
			},
		},
		LiveKit: &dto.LiveKit{
			URL:   "wss://lk.test",
			Token: "tok_caller_" + req.CreatorUserID,
		},
		E2EERequired: req.E2EERequired,
	}, nil
}

func (f *fakeCallMeetingCreator) CreateDirectCallMeeting(_ context.Context, req *dto.CreateDirectCallMeetingReq) (*dto.CreateDirectCallMeetingResp, error) {
	f.createRoomCount++
	if req != nil {
		cp := *req
		f.lastDirectReq = &cp
	}
	if f.directErr != nil {
		return nil, f.directErr
	}
	if f.err != nil {
		if f.rtc != nil && f.rtc.partialCloseOnCreatorErr {
			_ = f.rtc.CloseRoom(context.Background(), "900000001")
		}
		return nil, f.err
	}
	if f.rtc != nil && f.rtc.joinTokenErr != nil {
		_ = f.rtc.CloseRoom(context.Background(), "900000001")
		return nil, f.rtc.joinTokenErr
	}
	const mid = "900000001"
	f.meetings.mu.Lock()
	f.meetings.meetings[mid] = &model.MeetingInfo{
		MeetingID:          mid,
		Title:              req.Title,
		CreatorUserID:      req.CallerUserID,
		MeetingType:        model.MeetingTypeDirectCall,
		DirectCallID:       req.CallID,
		DirectCallerUserID: req.CallerUserID,
		DirectCalleeUserID: req.CalleeUserID,
		Status:             model.MeetingStatusInProgress,
		E2EERequired:       req.E2EERequired,
	}
	f.meetings.mu.Unlock()
	return &dto.CreateDirectCallMeetingResp{
		MeetingID: mid,
		CallerLiveKit: &dto.LiveKit{
			URL:   "wss://lk.test",
			Token: "tok_caller_" + req.CallerUserID,
		},
		CalleeLiveKit: &dto.LiveKit{
			URL:   "wss://lk.test",
			Token: "tok_callee_" + req.CalleeUserID,
		},
		E2EERequired: req.E2EERequired,
	}, nil
}

type fakeCallRTC struct {
	mu                       sync.Mutex
	rooms                    []*lklivekit.Room
	room                     *lklivekit.Room
	participants             []*lklivekit.ParticipantInfo
	participantsByRoom       map[string][]*lklivekit.ParticipantInfo
	getAllRoomsCalls         atomic.Int64
	getParticipantCalls      atomic.Int64
	closedRooms              []string
	joinTokenErr             error
	getParticipantsErr       error
	partialCloseOnCreatorErr bool
	invitedCalls             int
	lastIssuedGrant          *livekit.MediaPublishGrant
}

func (f *fakeCallRTC) GetAllRooms(_ context.Context) ([]*lklivekit.Room, error) {
	f.getAllRoomsCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rooms, nil
}

func (f *fakeCallRTC) GetRoom(_ context.Context, roomID string) (*lklivekit.Room, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.room != nil && (f.room.Name == "" || f.room.Name == roomID) {
		return f.room, nil
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("room not found")
}

func (f *fakeCallRTC) ListParticipants(_ context.Context, roomID string) ([]*lklivekit.ParticipantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.participantsByRoom != nil {
		if ps, ok := f.participantsByRoom[roomID]; ok {
			return ps, nil
		}
	}
	return f.participants, nil
}

func (f *fakeCallRTC) GetParticipantUserIDs(_ context.Context, roomID string) ([]string, error) {
	f.getParticipantCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getParticipantsErr != nil {
		return nil, f.getParticipantsErr
	}
	list := f.participants
	if f.participantsByRoom != nil {
		if ps, ok := f.participantsByRoom[roomID]; ok {
			list = ps
		} else {
			list = nil
		}
	}
	var out []string
	for _, p := range list {
		out = append(out, p.Identity)
	}
	return out, nil
}

func (f *fakeCallRTC) GetJoinToken(_ context.Context, _ string, identity string, _ *dto.ParticipantMetaData, _ bool) (string, string, error) {
	if f.joinTokenErr != nil {
		return "", "", f.joinTokenErr
	}
	return "tok_" + identity, "wss://lk.test", nil
}

func (f *fakeCallRTC) GetJoinTokenWithGrant(_ context.Context, _ string, identity string, _ *dto.ParticipantMetaData, grant livekit.MediaPublishGrant) (string, string, error) {
	cp := grant
	f.lastIssuedGrant = &cp
	if f.joinTokenErr != nil {
		return "", "", f.joinTokenErr
	}
	return "tok_" + identity, "wss://lk.test", nil
}

func (f *fakeCallRTC) CloseRoom(_ context.Context, roomID string) error {
	f.closedRooms = append(f.closedRooms, roomID)
	return nil
}

func (f *fakeCallRTC) InvitationAdmissionVersion(_ context.Context, _, _ string) (string, error) {
	return "adm_v1", nil
}

func (f *fakeCallRTC) GetInvitedJoinToken(_ context.Context, _ string, identity string, _ *dto.ParticipantMetaData, version string) (string, string, error) {
	f.invitedCalls++
	if f.joinTokenErr != nil {
		return "", "", f.joinTokenErr
	}
	return "tok_inv_" + identity + "_" + version, "wss://lk.test", nil
}

func (f *fakeCallRTC) GetInvitedJoinTokenWithGrant(_ context.Context, _ string, identity string, _ *dto.ParticipantMetaData, version string, grant livekit.MediaPublishGrant) (string, string, error) {
	f.invitedCalls++
	cp := grant
	f.lastIssuedGrant = &cp
	if f.joinTokenErr != nil {
		return "", "", f.joinTokenErr
	}
	return "tok_inv_" + identity + "_" + version, "wss://lk.test", nil
}

func random32Base64(t *testing.T) string {
	t.Helper()
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(buf[:])
}

func TestDirectCallLazyRoomCreationGlareAndCompensation(t *testing.T) {
	ctx := context.Background()
	meetings := &fakeCallMeetings{meetings: make(map[string]*model.MeetingInfo)}
	users := &fakeCallUsers{users: map[string]*model.User{
		"u_alice":   {UserID: "u_alice", Nickname: "Alice"},
		"u_bob":     {UserID: "u_bob", Nickname: "Bob"},
		"u_blocked": {UserID: "u_blocked", Nickname: "Blocked"},
	}}
	contacts := &fakeContacts{blocked: map[string]bool{"u_blocked:u_alice": true}}
	rtc := &fakeCallRTC{}
	creator := &fakeCallMeetingCreator{meetings: meetings, rtc: rtc}

	svc := NewService(Options{
		Meetings:       meetings,
		Users:          users,
		Contacts:       contacts,
		MeetingCreator: creator,
		RTC:            rtc,
	})
	defer svc.Close()

	// 1. Blocked callee rejected with 300001.
	if _, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_blocked", Mode: dto.CallModeDirect,
	}); !errs.IsCode(err, errs.ContactBlockedError) {
		t.Fatalf("blocked err = %v, want code %d", err, errs.ContactBlockedError)
	}

	// 2. StartCall does NOT create a LiveKit room lazily.
	startResp, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect, MediaType: dto.CallMediaAudio,
	})
	if err != nil {
		t.Fatalf("StartCall failed: %v", err)
	}
	if creator.createRoomCount != 0 || len(meetings.meetings) != 0 {
		t.Fatalf("expected 0 rooms before accept, got rooms=%d meetings=%d", creator.createRoomCount, len(meetings.meetings))
	}

	// 3. Glare: Bob calling Alice concurrently returns CallBusyError.
	if _, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_bob", CalleeUserID: "u_alice", Mode: dto.CallModeDirect,
	}); !errs.IsCode(err, errs.CallBusyError) {
		t.Fatalf("glare err = %v, want code %d", err, errs.CallBusyError)
	}

	// 4. GetActiveIncomingCall returns ringing call for Bob.
	activeResp, err := svc.GetActiveIncomingCall(ctx, &dto.GetActiveIncomingCallReq{UserID: "u_bob"})
	if err != nil || activeResp.Session == nil || activeResp.Session.CallID != startResp.Session.CallID {
		t.Fatalf("expected active call %s, got %+v err=%v", startResp.Session.CallID, activeResp, err)
	}

	// 5. Bob accepts -> lazily creates room once and returns callee credentials.
	accResp, err := svc.AcceptCall(ctx, &dto.AcceptCallReq{
		CallID: startResp.Session.CallID, CalleeUserID: "u_bob",
	})
	if err != nil {
		t.Fatalf("AcceptCall failed: %v", err)
	}
	if creator.createRoomCount != 1 || accResp.LiveKit == nil || accResp.LiveKit.MeetingID == "" || accResp.LiveKit.Token == "" {
		t.Fatalf("unexpected AcceptCall result: count=%d resp=%+v", creator.createRoomCount, accResp)
	}

	// 6. Canceling already accepted call fails with CallAlreadyEndedError.
	if _, err := svc.CancelCall(ctx, &dto.CancelCallReq{
		CallID: startResp.Session.CallID, CallerUserID: "u_alice",
	}); !errs.IsCode(err, errs.CallAlreadyEndedError) {
		t.Fatalf("cancel after accept err = %v, want code %d", err, errs.CallAlreadyEndedError)
	}

	// 7. Compensation on direct-call creation failure vs invite failure preserving existing room.
	delete(meetings.meetings, "900000001")
	rtc.joinTokenErr = errors.New("livekit sign error")
	startDirectFail, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	})
	if err != nil {
		t.Fatalf("StartCall direct fail case: %v", err)
	}
	if _, err := svc.AcceptCall(ctx, &dto.AcceptCallReq{
		CallID: startDirectFail.Session.CallID, CalleeUserID: "u_bob",
	}); err == nil {
		t.Fatal("expected AcceptCall failure on direct call creation error")
	}
	if len(rtc.closedRooms) != 1 || rtc.closedRooms[0] != "900000001" {
		t.Fatalf("expected direct room closed on failure, got %v", rtc.closedRooms)
	}
	if _, leaked := meetings.meetings["900000001"]; leaked {
		t.Fatalf("expected direct meeting not persisted on failure, got %+v", meetings.meetings["900000001"])
	}

	// Invite failure never closes existing room.
	rtc.closedRooms = nil
	e2eeOff := false
	meetings.meetings["existing_room_1"] = &model.MeetingInfo{
		MeetingID: "existing_room_1", Status: model.MeetingStatusInProgress, E2EERequired: &e2eeOff,
	}
	rtc.participants = []*lklivekit.ParticipantInfo{{Identity: "u_alice"}}
	startInvite, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeMeetingInvite, MeetingID: "existing_room_1",
	})
	if err != nil {
		t.Fatalf("StartCall invite failed: %v", err)
	}
	if _, err := svc.AcceptCall(ctx, &dto.AcceptCallReq{
		CallID: startInvite.Session.CallID, CalleeUserID: "u_bob",
	}); err == nil {
		t.Fatal("expected AcceptCall invite failure")
	}
	if len(rtc.closedRooms) != 0 || meetings.meetings["existing_room_1"].Status != model.MeetingStatusInProgress {
		t.Fatalf("invite failure altered existing room: closed=%v status=%s", rtc.closedRooms, meetings.meetings["existing_room_1"].Status)
	}
	rtc.joinTokenErr = nil
	retryInvite, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeMeetingInvite, MeetingID: "existing_room_1",
	})
	if err != nil {
		t.Fatalf("retry invite failed: %v", err)
	}
	accInvite, err := svc.AcceptCall(ctx, &dto.AcceptCallReq{
		CallID: retryInvite.Session.CallID, CalleeUserID: "u_bob",
	})
	if err != nil || accInvite.LiveKit == nil || rtc.invitedCalls == 0 {
		t.Fatalf("retry invite accept failed: resp=%+v err=%v", accInvite, err)
	}
}

func TestRedisLuaCallTransitionsGlareTimeoutAndE2EEKeyConfirmation(t *testing.T) {
	_, rdb := startMiniRedis(t)

	e2eeOn := true
	meetings := &fakeCallMeetings{meetings: map[string]*model.MeetingInfo{
		"m_e2ee": {
			MeetingID:     "m_e2ee",
			Title:         "E2EE Room",
			CreatorUserID: "u_alice",
			Status:        model.MeetingStatusInProgress,
			E2EERequired:  &e2eeOn,
		},
	}}
	users := &fakeCallUsers{users: map[string]*model.User{
		"u_alice": {UserID: "u_alice", Nickname: "Alice"},
		"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
	}}
	rtc := &fakeCallRTC{
		room:         &lklivekit.Room{Name: "m_e2ee", Sid: "RM_e2ee_1"},
		participants: []*lklivekit.ParticipantInfo{{Identity: "u_alice"}},
	}

	svc := NewService(Options{
		Meetings:        meetings,
		Users:           users,
		RTC:             rtc,
		Redis:           rdb,
		RingingDuration: 2 * time.Second,
	})
	defer svc.Close()

	aliceCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_alice", SessionID: "sess_alice"})
	bobCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_bob", SessionID: "sess_bob"})
	otherBobCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_bob", SessionID: "sess_bob_other"})

	// Missing KeyOffer / KeyRoomSID must fail.
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeMeetingInvite, MeetingID: "m_e2ee", E2EERequired: true,
	}); !errs.IsCode(err, errs.CallPermissionDeniedError) {
		t.Fatalf("missing key offer err = %v, want CallPermissionDeniedError", err)
	}

	keyOffer := random32Base64(t)
	startResp, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeMeetingInvite,
		MeetingID:    "m_e2ee",
		E2EERequired: true,
		KeyOffer:     keyOffer,
		KeyRoomSID:   "RM_e2ee_1",
	})
	if err != nil {
		t.Fatalf("StartCall E2EE invite failed: %v", err)
	}
	if !meetings.meetings["m_e2ee"].InviteKeyConfirmationRequired {
		t.Fatal("expected invite_key_confirmation_required set on meeting")
	}

	callID := startResp.Session.CallID

	// Glare on Bob via Redis Lua.
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeMeetingInvite, MeetingID: "m_e2ee",
		E2EERequired: true, KeyOffer: keyOffer, KeyRoomSID: "RM_e2ee_1",
	}); !errs.IsCode(err, errs.CallBusyError) {
		t.Fatalf("redis invite glare err = %v, want CallBusyError", err)
	}

	// Accepting BEFORE key confirmation completes must fail with CallPermissionDeniedError.
	if _, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID: callID, CalleeUserID: "u_bob",
	}); !errs.IsCode(err, errs.CallPermissionDeniedError) {
		t.Fatalf("accept before key confirmation err = %v, want CallPermissionDeniedError", err)
	}

	// Step 1: Bob queries status -> "offered".
	st1, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID: callID, CalleeUserID: "u_bob", KeyStep: "status",
	})
	if err != nil || st1.KeyState == nil || st1.KeyState.Step != "offered" {
		t.Fatalf("key status step failed: resp=%+v err=%v", st1, err)
	}

	// Step 2: Bob proves key possession -> "proved" bound to sess_bob.
	keyMsg := random32Base64(t)
	keyProof := random32Base64(t)
	st2, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID: callID, CalleeUserID: "u_bob", KeyStep: "prove", KeyMessage: keyMsg, KeyProof: keyProof,
	})
	if err != nil || st2.KeyState == nil || st2.KeyState.Step != "proved" {
		t.Fatalf("key prove step failed: resp=%+v err=%v", st2, err)
	}

	// Another session for Bob cannot hijack or reject once sess_bob claimed confirmation.
	if _, err := svc.AcceptCall(otherBobCtx, &dto.AcceptCallReq{
		CallID: callID, CalleeUserID: "u_bob", KeyStep: "status",
	}); !errs.IsCode(err, errs.CallPermissionDeniedError) {
		t.Fatalf("other session hijack err = %v, want CallPermissionDeniedError", err)
	}

	// Step 3: Alice confirms -> "confirmed".
	confirmProof := random32Base64(t)
	st3, err := svc.AcceptCall(aliceCtx, &dto.AcceptCallReq{
		CallID: callID, CalleeUserID: "u_alice", KeyStep: "confirm", KeyProof: confirmProof,
	})
	if err != nil || st3.KeyState == nil || st3.KeyState.Step != "confirmed" {
		t.Fatalf("key confirm step failed: resp=%+v err=%v", st3, err)
	}

	// Step 4: Bob completes AcceptCall from sess_bob -> succeeds and issues invited token.
	finalResp, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID: callID, CalleeUserID: "u_bob",
	})
	if err != nil || finalResp.LiveKit == nil || finalResp.LiveKit.Token == "" {
		t.Fatalf("final E2EE AcceptCall failed: resp=%+v err=%v", finalResp, err)
	}
}

func TestRedisDirectCallTimeoutWatch(t *testing.T) {
	_, rdb := startMiniRedis(t)
	svc := NewService(Options{
		Redis:           rdb,
		RingingDuration: 60 * time.Millisecond,
	})
	defer svc.Close()

	resp, err := svc.StartCall(context.Background(), &dto.StartCallReq{
		CallerUserID: "u_a", CalleeUserID: "u_b", Mode: dto.CallModeDirect,
	})
	if err != nil {
		t.Fatalf("StartCall failed: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		sess, gErr := svc.getCallSession(context.Background(), resp.Session.CallID)
		if gErr == nil && sess.State == dto.CallStateTimeout {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("timed out waiting for watchCallTimeout to transition call to timeout")
}

func TestHandleLiveKitWebhookEvent_AgentFilterDedupAndOrdering(t *testing.T) {
	_, rdb := startMiniRedis(t)
	ctx := context.Background()
	hub := events.NewHub(rdb)
	svc := NewService(Options{
		Redis:    rdb,
		EventHub: hub,
	})
	defer svc.Close()

	// 1. AI agents ignored safely.
	for _, tc := range []dto.LiveKitWebhookEventReq{
		{Event: "participant_joined", RoomName: "r1", ParticipantIdentity: "lk-agent-transcriber"},
		{Event: "participant_joined", RoomName: "r1", ParticipantIdentity: "agent-123"},
		{Event: "participant_joined", RoomName: "r1", ParticipantIdentity: "u_custom", ParticipantKind: "AGENT"},
	} {
		resp, err := svc.HandleLiveKitWebhookEvent(ctx, &tc)
		if err != nil || !resp.Handled {
			t.Fatalf("expected agent webhook ignored cleanly: tc=%+v resp=%+v err=%v", tc, resp, err)
		}
		if mID, _ := hub.GetUserInMeeting(ctx, tc.ParticipantIdentity); mID != "" {
			t.Fatalf("agent %s should not mark presence in_meeting", tc.ParticipantIdentity)
		}
	}

	// 2. EventID deduplication & monotonic CreatedAt ordering.
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID: "evt_1", CreatedAt: 100, Event: "participant_joined", RoomName: "r1", ParticipantIdentity: "u_1",
	}); err != nil {
		t.Fatal(err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_1"); mID != "r1" {
		t.Fatalf("expected u_1 in_meeting r1, got %q", mID)
	}
	if svc.allowWebhookEvent(ctx, "evt_1", "participant_joined", "r1", "u_1", 100) {
		t.Fatal("duplicate eventID evt_1 must be rejected")
	}
	if !svc.allowWebhookEvent(ctx, "evt_2", "participant_left", "r1", "u_1", 100) {
		t.Fatal("same-second leave after join should be allowed")
	}
	if svc.allowWebhookEvent(ctx, "evt_3", "participant_joined", "r1", "u_1", 100) {
		t.Fatal("stale join in same second after leave must be rejected")
	}
	if svc.allowWebhookEvent(ctx, "evt_4", "participant_joined", "r1", "u_1", 99) {
		t.Fatal("older timestamp event must be rejected")
	}

	// 3. room_finished clears ad-hoc tracked participants even when meeting record is absent.
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID: "evt_5", CreatedAt: 101, Event: "participant_joined", RoomName: "r_adhoc", ParticipantIdentity: "u_adhoc",
	}); err != nil {
		t.Fatal(err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_adhoc"); mID != "r_adhoc" {
		t.Fatalf("expected u_adhoc in_meeting r_adhoc, got %q", mID)
	}
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID: "evt_6", CreatedAt: 102, Event: "room_finished", RoomName: "r_adhoc",
	}); err != nil {
		t.Fatal(err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_adhoc"); mID != "" {
		t.Fatalf("expected room_finished to clear ad-hoc user u_adhoc, got %q", mID)
	}
}

type recordedPush struct {
	provider string
	userID   string
	deviceID string
	msg      push.WakePayload
}

type capturingPushProvider struct {
	name string
	ch   chan recordedPush
}

func newCapturingPushProvider(name string) *capturingPushProvider {
	return &capturingPushProvider{name: name, ch: make(chan recordedPush, 32)}
}

func (p *capturingPushProvider) Name() string { return p.name }

func (p *capturingPushProvider) Send(_ context.Context, target *push.DeviceToken, msg push.WakePayload) push.SendResult {
	p.ch <- recordedPush{provider: p.name, userID: target.UserID, deviceID: target.DeviceID, msg: msg}
	return push.SendResult{Delivered: true}
}

func waitPushEvent(t *testing.T, ch <-chan recordedPush, wantType string) recordedPush {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case rec := <-ch:
			if rec.msg.Type == wantType {
				return rec
			}
		case <-deadline:
			t.Fatalf("timed out waiting for push event type=%s", wantType)
			return recordedPush{}
		}
	}
}

func TestPushTokenLifecycle_AccountSwitch_CallHooks_AndCleanup(t *testing.T) {
	pushStore := newMemPushTokenStore()
	miFake := newCapturingPushProvider(push.ProviderMiPush)
	dispatcher := push.NewDispatcherWithProviders(NewPushTokenAdapter(pushStore), 2*time.Second, nil, miFake)

	meetings := &fakeCallMeetings{meetings: make(map[string]*model.MeetingInfo)}
	users := &fakeCallUsers{users: map[string]*model.User{
		"u_alice": {UserID: "u_alice", Nickname: "Alice"},
		"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
	}}
	rtc := &fakeCallRTC{}
	creator := &fakeCallMeetingCreator{meetings: meetings, rtc: rtc}

	svc := NewService(Options{
		Meetings:       meetings,
		Users:          users,
		MeetingCreator: creator,
		RTC:            rtc,
		PushTokens:     pushStore,
		PushDispatcher: dispatcher,
	})
	defer svc.Close()

	aliceCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_alice"})
	bobCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_bob"})

	// 1. IDOR guard rejects mismatched userID.
	if _, err := svc.RegisterPushToken(aliceCtx, &dto.RegisterPushTokenReq{
		UserID: "u_bob", DeviceID: "dev_shared", Platform: push.PlatformAndroid, Provider: push.ProviderMiPush, Token: "tok_shared",
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("IDOR register err = %v, want MeetingAuthCheckError", err)
	}

	// 2. Account switch reassigns ownership on same (provider, token).
	if _, err := svc.RegisterPushToken(aliceCtx, &dto.RegisterPushTokenReq{
		DeviceID: "dev_shared", Platform: push.PlatformAndroid, Provider: push.ProviderMiPush, Token: "tok_shared", AppID: "com.cohavora.android",
	}); err != nil {
		t.Fatalf("RegisterPushToken alice: %v", err)
	}
	if _, err := svc.RegisterPushToken(bobCtx, &dto.RegisterPushTokenReq{
		DeviceID: "dev_bob_new", Platform: push.PlatformAndroid, Provider: push.ProviderMiPush, Token: "tok_shared", AppID: "com.cohavora.android",
	}); err != nil {
		t.Fatalf("RegisterPushToken bob: %v", err)
	}
	aliceTokens, _ := pushStore.FindByUserID(context.Background(), "u_alice")
	bobTokens, _ := pushStore.FindByUserID(context.Background(), "u_bob")
	if len(aliceTokens) != 0 || len(bobTokens) != 1 || bobTokens[0].DeviceID != "dev_bob_new" {
		t.Fatalf("account switch failed: alice=%d bob=%+v", len(aliceTokens), bobTokens)
	}

	// 3. StartCall + CancelCall wake pushes.
	start1, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	})
	if err != nil {
		t.Fatalf("StartCall #1 failed: %v", err)
	}
	pIn := waitPushEvent(t, miFake.ch, push.EventCallIncoming)
	if pIn.userID != "u_bob" || pIn.msg.CallID != start1.Session.CallID {
		t.Fatalf("unexpected incoming push: %+v", pIn)
	}
	if _, err := svc.CancelCall(aliceCtx, &dto.CancelCallReq{CallID: start1.Session.CallID}); err != nil {
		t.Fatalf("CancelCall #1 failed: %v", err)
	}
	if pCancel := waitPushEvent(t, miFake.ch, push.EventCallCancelled); pCancel.msg.CallID != start1.Session.CallID {
		t.Fatalf("unexpected cancel push: %+v", pCancel)
	}

	// 4. StartCall + AcceptCall -> call.ended push.
	start2, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	})
	if err != nil {
		t.Fatalf("StartCall #2 failed: %v", err)
	}
	waitPushEvent(t, miFake.ch, push.EventCallIncoming)
	if _, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{CallID: start2.Session.CallID}); err != nil {
		t.Fatalf("AcceptCall #2 failed: %v", err)
	}
	if pEnd := waitPushEvent(t, miFake.ch, push.EventCallEnded); pEnd.msg.CallID != start2.Session.CallID {
		t.Fatalf("unexpected accept end push: %+v", pEnd)
	}

	// 5. UnregisterPushToken deletes device token.
	if _, err := svc.UnregisterPushToken(bobCtx, &dto.UnregisterPushTokenReq{
		DeviceID: "dev_bob_new", Provider: push.ProviderMiPush,
	}); err != nil {
		t.Fatalf("UnregisterPushToken failed: %v", err)
	}
	bobAfter, _ := pushStore.FindByUserID(context.Background(), "u_bob")
	if len(bobAfter) != 0 {
		t.Fatalf("expected bob push tokens cleared, got %+v", bobAfter)
	}
}

func TestStartCallPresencePreservedOnTransientRPCErrorAndClearedOnNotFound(t *testing.T) {
	_, rdb := startMiniRedis(t)
	hub := events.NewHub(rdb)
	rtc := &fakeCallRTC{
		getParticipantsErr: errors.New("sfu temporary timeout"),
	}
	users := &fakeCallUsers{
		users: map[string]*model.User{
			"u_alice": {UserID: "u_alice", Nickname: "Alice"},
			"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
		},
	}
	svc := NewService(Options{
		Redis:    rdb,
		EventHub: hub,
		Users:    users,
		RTC:      rtc,
	})
	defer svc.Close()
	ctx := context.Background()
	if err := hub.SetUserInMeeting(ctx, "u_bob", "room_901"); err != nil {
		t.Fatal(err)
	}

	// Transient RPC error must preserve Redis presence and fail-close StartCall.
	aliceCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_alice"})
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	}); err == nil {
		t.Fatalf("expected StartCall to fail-close on transient GetParticipantUserIDs error")
	}
	if cached, err := hub.GetUserInMeeting(ctx, "u_bob"); err != nil || cached != "room_901" {
		t.Fatalf("expected presence preserved on transient RPC error, got cached=%q err=%v", cached, err)
	}

	// Explicit NotFound clears stale presence and allows the call to proceed.
	rtc.getParticipantsErr = errs.ErrRecordNotFound.WrapMsg("room does not exist")
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	}); err != nil {
		t.Fatalf("expected StartCall to proceed after stale room NotFound, got %v", err)
	}
	if cached, err := hub.GetUserInMeeting(ctx, "u_bob"); err != nil || cached != "" {
		t.Fatalf("expected stale presence cleared after NotFound, got cached=%q err=%v", cached, err)
	}
}

func TestStartCallPresencePreservedOnEndpointNotFound(t *testing.T) {
	_, rdb := startMiniRedis(t)
	hub := events.NewHub(rdb)
	rtc := &fakeCallRTC{
		getParticipantsErr: errors.New("endpoint not found"),
	}
	users := &fakeCallUsers{
		users: map[string]*model.User{
			"u_alice": {UserID: "u_alice", Nickname: "Alice"},
			"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
		},
	}
	svc := NewService(Options{
		Redis:    rdb,
		EventHub: hub,
		Users:    users,
		RTC:      rtc,
	})
	defer svc.Close()
	ctx := context.Background()
	if err := hub.SetUserInMeeting(ctx, "u_bob", "room_901"); err != nil {
		t.Fatal(err)
	}

	aliceCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_alice"})
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	}); err == nil {
		t.Fatalf("expected StartCall to fail-close on endpoint not found")
	}
	if cached, err := hub.GetUserInMeeting(ctx, "u_bob"); err != nil || cached != "room_901" {
		t.Fatalf("expected presence preserved on endpoint not found, got cached=%q err=%v", cached, err)
	}
}

func TestStartCallRecoversBusyWhenRedisPresenceDeleted(t *testing.T) {
	_, rdb := startMiniRedis(t)
	hub := events.NewHub(rdb)
	rtc := &fakeCallRTC{
		rooms: []*lklivekit.Room{
			{Name: "room_live_busy", NumParticipants: 1},
		},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "u_bob"},
		},
	}
	users := &fakeCallUsers{
		users: map[string]*model.User{
			"u_alice": {UserID: "u_alice", Nickname: "Alice"},
			"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
		},
	}
	svc := NewService(Options{
		Redis:    rdb,
		EventHub: hub,
		Users:    users,
		RTC:      rtc,
	})
	defer svc.Close()
	ctx := context.Background()
	if err := hub.SetUserInMeeting(ctx, "u_bob", "room_live_busy"); err != nil {
		t.Fatal(err)
	}
	// Delete only the active-meeting Redis key while Bob remains in the room.
	if err := rdb.Del(ctx, "om:presence:meeting:u_bob").Err(); err != nil {
		t.Fatal(err)
	}

	aliceCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_alice"})
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	}); !errs.IsCode(err, errs.CallBusyError) {
		t.Fatalf("expected CallBusyError after Redis presence deletion, got %v", err)
	}
	if healed, err := hub.GetUserInMeeting(ctx, "u_bob"); err != nil || healed != "room_live_busy" {
		t.Fatalf("expected presence healed to room_live_busy, got %q err=%v", healed, err)
	}
}

func TestStartCallRecoversBusyWhenRedisPresenceDeletedAndListRoomsReportsZeroCount(t *testing.T) {
	_, rdb := startMiniRedis(t)
	hub := events.NewHub(rdb)
	rtc := &fakeCallRTC{
		rooms: []*lklivekit.Room{
			{Name: "room_live_busy", NumParticipants: 0},
		},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "u_bob"},
		},
	}
	users := &fakeCallUsers{
		users: map[string]*model.User{
			"u_alice": {UserID: "u_alice", Nickname: "Alice"},
			"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
		},
	}
	svc := NewService(Options{
		Redis:    rdb,
		EventHub: hub,
		Users:    users,
		RTC:      rtc,
	})
	defer svc.Close()
	ctx := context.Background()
	if err := hub.SetUserInMeeting(ctx, "u_bob", "room_live_busy"); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Del(ctx, "om:presence:meeting:u_bob").Err(); err != nil {
		t.Fatal(err)
	}

	aliceCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_alice"})
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice", CalleeUserID: "u_bob", Mode: dto.CallModeDirect,
	}); !errs.IsCode(err, errs.CallBusyError) {
		t.Fatalf("expected CallBusyError when ListRooms lags NumParticipants at 0, got %v", err)
	}
	if healed, err := hub.GetUserInMeeting(ctx, "u_bob"); err != nil || healed != "room_live_busy" {
		t.Fatalf("expected presence healed to room_live_busy, got %q err=%v", healed, err)
	}
}

func TestDirectCallTargetedDeliveryPendingRecoveryAndIsolation(t *testing.T) {
	mr, rdb := startMiniRedis(t)
	hub := events.NewHub(rdb)
	meetings := &fakeCallMeetings{meetings: make(map[string]*model.MeetingInfo)}
	users := &fakeCallUsers{users: map[string]*model.User{
		"u_alice":   {UserID: "u_alice", Nickname: "Alice"},
		"u_bob":     {UserID: "u_bob", Nickname: "Bob"},
		"u_charlie": {UserID: "u_charlie", Nickname: "Charlie"},
	}}
	rtc := &fakeCallRTC{}
	creator := &fakeCallMeetingCreator{meetings: meetings, rtc: rtc}

	svc := NewService(Options{
		Redis:          rdb,
		EventHub:       hub,
		Meetings:       meetings,
		Users:          users,
		MeetingCreator: creator,
		RTC:            rtc,
	})
	defer svc.Close()

	aliceCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_alice", SessionID: "sess_alice_1"})
	bobCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_bob", SessionID: "sess_bob_1"})

	// 1. StartCall stores CallerSessionID atomically in Redis and strips internal fields from public DTO.
	startResp, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeDirect,
		MediaType:    dto.CallMediaVideo,
	})
	if err != nil {
		t.Fatalf("StartCall failed: %v", err)
	}
	if startResp.Session.CallerSessionID != "" || startResp.Session.AcceptedSessionID != "" || startResp.Session.AdmissionVersion != "" {
		t.Fatalf("public StartCall DTO leaked internal session fields: %+v", startResp.Session)
	}
	activeResp, err := svc.GetActiveIncomingCall(bobCtx, &dto.GetActiveIncomingCallReq{UserID: "u_bob"})
	if err != nil || activeResp.Session == nil || activeResp.Session.CallerSessionID != "" {
		t.Fatalf("GetActiveIncomingCall leaked CallerSessionID or failed: %+v err=%v", activeResp, err)
	}

	// 2. AcceptCall passes both UserID & SessionID to CreateDirectCallMeeting and routes call.accepted strictly to sess_alice_1.
	mr.mu.Lock()
	mr.pubLog = nil
	mr.mu.Unlock()

	accResp, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID:       startResp.Session.CallID,
		CalleeUserID: "u_bob",
	})
	if err != nil {
		t.Fatalf("AcceptCall failed: %v", err)
	}
	if accResp.Session.CallerSessionID != "" || accResp.Session.AcceptedSessionID != "" {
		t.Fatalf("public AcceptCall DTO leaked internal session fields: %+v", accResp.Session)
	}
	if creator.lastDirectReq == nil ||
		creator.lastDirectReq.CallerUserID != "u_alice" || creator.lastDirectReq.CallerSessionID != "sess_alice_1" ||
		creator.lastDirectReq.CalleeUserID != "u_bob" || creator.lastDirectReq.CalleeSessionID != "sess_bob_1" {
		t.Fatalf("CreateDirectCallMeeting received unexpected req: %+v", creator.lastDirectReq)
	}

	// Inspect Redis pubsub envelopes published for Alice & Bob.
	var sawAliceAccepted, sawAliceHandled, sawBobHandled bool
	mr.mu.Lock()
	pubs := append([]string(nil), mr.pubLog...)
	mr.mu.Unlock()
	for _, entry := range pubs {
		parts := strings.SplitN(entry, "|", 2)
		if len(parts) != 2 {
			continue
		}
		se, ok := events.ParseShardedUserEventFull([]byte(parts[1]))
		if !ok {
			continue
		}
		var env events.Envelope
		if err := json.Unmarshal(se.Envelope, &env); err != nil {
			continue
		}
		switch {
		case se.UserID == "u_alice" && env.Type == events.TypeCallAccepted:
			sawAliceAccepted = true
			if len(se.TargetSessionIDs) != 1 || se.TargetSessionIDs[0] != "sess_alice_1" {
				t.Fatalf("call.accepted must target only sess_alice_1, got %+v", se.TargetSessionIDs)
			}
			if !strings.Contains(string(env.Payload), "tok_caller_u_alice") {
				t.Fatalf("call.accepted missing caller token: %s", string(env.Payload))
			}
		case se.UserID == "u_alice" && env.Type == events.TypeCallHandledElsewhere:
			sawAliceHandled = true
			if len(se.ExcludeSessionIDs) != 1 || se.ExcludeSessionIDs[0] != "sess_alice_1" {
				t.Fatalf("caller handled_elsewhere must exclude sess_alice_1, got %+v", se.ExcludeSessionIDs)
			}
			if strings.Contains(string(env.Payload), "tok_caller_") || strings.Contains(string(env.Payload), "meetingID") {
				t.Fatalf("caller handled_elsewhere leaked token or meetingID: %s", string(env.Payload))
			}
		case se.UserID == "u_bob" && env.Type == events.TypeCallHandledElsewhere:
			sawBobHandled = true
			if len(se.ExcludeSessionIDs) != 1 || se.ExcludeSessionIDs[0] != "sess_bob_1" {
				t.Fatalf("callee handled_elsewhere must exclude sess_bob_1, got %+v", se.ExcludeSessionIDs)
			}
			if strings.Contains(string(env.Payload), "meetingID") || strings.Contains(string(env.Payload), "900000001") {
				t.Fatalf("direct_call callee handled_elsewhere leaked meetingID: %s", string(env.Payload))
			}
		}
	}
	if !sawAliceAccepted || !sawAliceHandled || !sawBobHandled {
		t.Fatalf("missing expected routed events: aliceAccepted=%v aliceHandled=%v bobHandled=%v", sawAliceAccepted, sawAliceHandled, sawBobHandled)
	}

	// 3. Pending accepted call recovery: wrong session gets nil; Peek does not delete;
	// Ack CAS mismatch preserves entry; Ack CAS match deletes entry.
	if rawOther, err := svc.PeekPendingAcceptedCall(context.Background(), "u_alice", "sess_alice_other"); err != nil || len(rawOther) != 0 {
		t.Fatalf("wrong session must not peek pending call.accepted, got raw=%s err=%v", string(rawOther), err)
	}
	rawFirst, err := svc.PeekPendingAcceptedCall(context.Background(), "u_alice", "sess_alice_1")
	if err != nil || len(rawFirst) == 0 || !strings.Contains(string(rawFirst), "tok_caller_u_alice") {
		t.Fatalf("matching caller session failed to peek pending call.accepted: raw=%s err=%v", string(rawFirst), err)
	}
	// Mismatched callID Ack must preserve the pending entry.
	if err := svc.AckPendingAcceptedCall(context.Background(), "u_alice", "sess_alice_1", "call_wrong"); err != nil {
		t.Fatalf("mismatched AckPendingAcceptedCall returned error: %v", err)
	}
	rawStill, err := svc.PeekPendingAcceptedCall(context.Background(), "u_alice", "sess_alice_1")
	if err != nil || len(rawStill) == 0 {
		t.Fatalf("mismatched Ack must not delete pending call.accepted, got raw=%s err=%v", string(rawStill), err)
	}
	// Matching callID Ack removes the pending entry atomically.
	if err := svc.AckPendingAcceptedCall(context.Background(), "u_alice", "sess_alice_1", startResp.Session.CallID); err != nil {
		t.Fatalf("matching AckPendingAcceptedCall failed: %v", err)
	}
	if rawSecond, err := svc.PeekPendingAcceptedCall(context.Background(), "u_alice", "sess_alice_1"); err != nil || len(rawSecond) != 0 {
		t.Fatalf("pending call.accepted must be cleared after matching Ack, got second=%s err=%v", string(rawSecond), err)
	}

	// 4. Direct call meeting cannot be invited into via StartCall(meeting_invite) or SetMeetingInvitees, and is hidden from GetMeetingInviteesBatch.
	rtc.participants = []*lklivekit.ParticipantInfo{{Identity: "u_alice"}}
	if _, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_charlie",
		Mode:         dto.CallModeMeetingInvite,
		MeetingID:    "900000001",
	}); !errs.IsCode(err, errs.CallPermissionDeniedError) {
		t.Fatalf("expected meeting_invite into direct_call rejected with CallPermissionDeniedError, got %v", err)
	}
	if _, err := svc.SetMeetingInvitees(aliceCtx, &dto.SetMeetingInviteesReq{
		MeetingID:      "900000001",
		OperatorUserID: "u_alice",
		InviteeUserIDs: []string{"u_charlie"},
	}); !errs.IsCode(err, errs.MeetingAuthCheckError) {
		t.Fatalf("expected SetMeetingInvitees on direct_call rejected with MeetingAuthCheckError, got %v", err)
	}
	batchResp, err := svc.GetMeetingInviteesBatch(aliceCtx, &dto.GetMeetingInviteesBatchReq{
		MeetingIDs: []string{"900000001"},
	})
	if err != nil {
		t.Fatalf("GetMeetingInviteesBatch failed: %v", err)
	}
	if _, leaked := batchResp.Invitees["900000001"]; leaked {
		t.Fatalf("GetMeetingInviteesBatch leaked direct_call meeting: %+v", batchResp.Invitees)
	}
}

func TestStage2MeetingInviteAcceptBindingUnblockAndStaleRejection(t *testing.T) {
	ctx := context.Background()
	mr, rdb := startMiniRedis(t)
	e2eeOff := false
	meetings := &fakeCallMeetings{meetings: map[string]*model.MeetingInfo{
		"m_inv_s2": {
			MeetingID:     "m_inv_s2",
			Title:         "Stage2 Invite Room",
			CreatorUserID: "u_alice",
			Status:        model.MeetingStatusInProgress,
			E2EERequired:  &e2eeOff,
		},
	}}
	users := &fakeCallUsers{users: map[string]*model.User{
		"u_alice": {UserID: "u_alice", Nickname: "Alice"},
		"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
	}}
	rtc := &fakeCallRTC{
		participants: []*lklivekit.ParticipantInfo{{Identity: "u_alice"}},
	}
	svc := NewService(Options{
		Meetings:        meetings,
		Users:           users,
		RTC:             rtc,
		Admission:       rtc,
		Redis:           rdb,
		RingingDuration: 5 * time.Second,
	})
	defer svc.Close()

	aliceCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_alice", SessionID: "sess_alice"})
	bobCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_bob", SessionID: "sess_bob_inv"})

	// 1. Accepting a valid meeting_invite binds callee session reliably and clears kicked marker.
	if err := rdb.Set(ctx, rediskeys.MeetingKickedParticipantKey("m_inv_s2", "u_bob"), "1", time.Hour).Err(); err != nil {
		t.Fatalf("seed kicked marker failed: %v", err)
	}
	invResp, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeMeetingInvite,
		MeetingID:    "m_inv_s2",
	})
	if err != nil {
		t.Fatalf("StartCall invite failed: %v", err)
	}
	accResp, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID:       invResp.Session.CallID,
		CalleeUserID: "u_bob",
	})
	if err != nil || accResp.LiveKit == nil || accResp.LiveKit.Token == "" {
		t.Fatalf("AcceptCall invite failed: resp=%+v err=%v", accResp, err)
	}
	if bound, err := rdb.Get(ctx, rediskeys.MeetingParticipantSessionKey("m_inv_s2", "u_bob")).Result(); err != nil || bound != "sess_bob_inv" {
		t.Fatalf("callee session binding = (%q, %v), want sess_bob_inv", bound, err)
	}
	if exists, _ := rdb.Exists(ctx, rediskeys.MeetingKickedParticipantKey("m_inv_s2", "u_bob")).Result(); exists != 0 {
		t.Fatalf("expected kicked marker cleared on AcceptCall(meeting_invite), still exists")
	}

	// 2. Stale meeting_invite rejected when target meeting transitions to Completed before AcceptCall.
	invResp2, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeMeetingInvite,
		MeetingID:    "m_inv_s2",
	})
	if err != nil {
		t.Fatalf("second StartCall invite failed: %v", err)
	}
	meetings.meetings["m_inv_s2"].Status = model.MeetingStatusCompleted
	if _, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID:       invResp2.Session.CallID,
		CalleeUserID: "u_bob",
	}); !errs.IsCode(err, errs.CallNotFoundError) {
		t.Fatalf("expected CallNotFoundError accepting invite to completed meeting, got %v", err)
	}

	_ = mr
}

func TestStage4AcceptCallMeetingInviteEnforcesRoomMediaPublishGrant(t *testing.T) {
	ctx := context.Background()
	mr, rdb := startMiniRedis(t)
	metaJSON, _ := json.Marshal(&dto.MeetingMetadata{
		Detail: &dto.MeetingInfoSetting{
			Info: &dto.MeetingInfo{
				SystemGenerated:       &dto.SystemGeneratedMeetingInfo{MeetingID: "m_s4_inv", CreatorUserID: "u_alice"},
				CreatorDefinedMeeting: &dto.CreatorDefinedMeetingInfo{HostUserID: "u_alice"},
			},
			Setting: &dto.MeetingSetting{
				CanParticipantsEnableCamera:     false,
				CanParticipantsUnmuteMicrophone: true,
				CanParticipantsShareScreen:      false,
			},
		},
	})
	e2eeOff := false
	meetings := &fakeCallMeetings{
		meetings: map[string]*model.MeetingInfo{
			"m_s4_inv": {
				MeetingID:     "m_s4_inv",
				CreatorUserID: "u_alice",
				Status:        model.MeetingStatusInProgress,
				E2EERequired:  &e2eeOff,
			},
		},
	}
	users := &fakeCallUsers{
		users: map[string]*model.User{
			"u_alice": {UserID: "u_alice", Nickname: "Alice"},
			"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
		},
	}
	rtc := &fakeCallRTC{
		room: &lklivekit.Room{Name: "m_s4_inv", Metadata: string(metaJSON)},
		participants: []*lklivekit.ParticipantInfo{
			{Identity: "u_alice"},
		},
	}
	svc := NewService(Options{
		Meetings:        meetings,
		Users:           users,
		RTC:             rtc,
		Admission:       rtc,
		Redis:           rdb,
		RingingDuration: 5 * time.Second,
	})
	defer svc.Close()

	aliceCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_alice", SessionID: "sess_alice"})
	bobCtx := reqctx.WithContext(ctx, reqctx.RequestContext{UserID: "u_bob", SessionID: "sess_bob"})
	invResp, err := svc.StartCall(aliceCtx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeMeetingInvite,
		MeetingID:    "m_s4_inv",
	})
	if err != nil {
		t.Fatalf("StartCall failed: %v", err)
	}
	if _, err := svc.AcceptCall(bobCtx, &dto.AcceptCallReq{
		CallID:       invResp.Session.CallID,
		CalleeUserID: "u_bob",
	}); err != nil {
		t.Fatalf("AcceptCall failed: %v", err)
	}
	if rtc.lastIssuedGrant == nil {
		t.Fatal("expected AcceptCall to issue grant-scoped invite token")
	}
	canPub, canData, srcs := livekit.EffectiveMediaGrant(*rtc.lastIssuedGrant)
	if !canPub || !canData || len(srcs) != 1 || srcs[0] != lklivekit.TrackSource_MICROPHONE {
		t.Fatalf("invited attendee grant = (pub=%v, data=%v, srcs=%v), want (true, true, [MICROPHONE])", canPub, canData, srcs)
	}
	_ = mr
}

func TestColdCacheMergedRoomScanAndIdleCaching(t *testing.T) {
	_, rdb := startMiniRedis(t)
	hub := events.NewHub(rdb)
	rtc := &fakeCallRTC{
		rooms: []*lklivekit.Room{
			{Name: "r_1"},
			{Name: "r_2"},
			{Name: "r_3"},
			{Name: "r_4"},
		},
		participantsByRoom: map[string][]*lklivekit.ParticipantInfo{
			"r_1": {{Identity: "u_other_1"}},
			"r_2": {{Identity: "u_other_2"}},
			"r_3": {{Identity: "u_other_3"}},
			"r_4": {{Identity: "u_other_4"}},
		},
	}
	svc := NewService(Options{
		Redis:    rdb,
		EventHub: hub,
		RTC:      rtc,
		Users: &fakeCallUsers{users: map[string]*model.User{
			"u_alice": {UserID: "u_alice", Nickname: "Alice"},
			"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
		}},
	})
	defer svc.Close()

	ctx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "u_alice"})
	resp, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeDirect,
	})
	if err != nil {
		t.Fatalf("StartCall failed: %v", err)
	}
	if got := rtc.getAllRoomsCalls.Load(); got != 1 {
		t.Fatalf("cold-cache direct StartCall GetAllRooms calls = %d, want 1", got)
	}
	if _, err := svc.CancelCall(ctx, &dto.CancelCallReq{CallID: resp.Session.CallID, CallerUserID: "u_alice"}); err != nil {
		t.Fatalf("CancelCall failed: %v", err)
	}
	// Both users should now be ConfirmedIdle -> second StartCall performs 0 GetAllRooms calls.
	if _, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeDirect,
	}); err != nil {
		t.Fatalf("second StartCall failed: %v", err)
	}
	if got := rtc.getAllRoomsCalls.Load(); got != 1 {
		t.Fatalf("warm idle StartCall triggered extra GetAllRooms: got %d, want 1", got)
	}
}

func TestPendingAcceptedCallPeekAckCASAndStaleCleanup(t *testing.T) {
	ctx := context.Background()

	runCase := func(t *testing.T, withRedis bool) {
		t.Helper()
		var rdb goredis.UniversalClient
		if withRedis {
			_, rdb = startMiniRedis(t)
		}
		meetings := &fakeCallMeetings{meetings: map[string]*model.MeetingInfo{
			"m_live": {MeetingID: "m_live", Status: model.MeetingStatusInProgress},
			"m_done": {MeetingID: "m_done", Status: model.MeetingStatusCompleted},
		}}
		svc := NewService(Options{Redis: rdb, Meetings: meetings})
		defer svc.Close()

		payload := map[string]any{
			"session": map[string]any{"callID": "call_123", "meetingID": "m_live"},
			"liveKit": map[string]any{"meetingID": "m_live", "token": "tok_1"},
		}
		svc.storePendingAcceptedCall(ctx, "u_a", "sess_1", payload)

		// Peek twice leaves key intact.
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_1"); err != nil || len(raw) == 0 {
			t.Fatalf("Peek #1 failed: raw=%s err=%v", string(raw), err)
		}
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_1"); err != nil || len(raw) == 0 {
			t.Fatalf("Peek #2 must still return entry: raw=%s err=%v", string(raw), err)
		}
		// Mismatched Ack preserves entry.
		if err := svc.AckPendingAcceptedCall(ctx, "u_a", "sess_1", "call_other"); err != nil {
			t.Fatalf("Ack mismatch err: %v", err)
		}
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_1"); err != nil || len(raw) == 0 {
			t.Fatalf("mismatched Ack deleted entry: raw=%s err=%v", string(raw), err)
		}
		// Clear for another meeting preserves entry.
		if err := svc.ClearPendingAcceptedCallForMeeting(ctx, "u_a", "sess_1", "m_other"); err != nil {
			t.Fatalf("Clear wrong meeting err: %v", err)
		}
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_1"); err != nil || len(raw) == 0 {
			t.Fatalf("Clear wrong meeting deleted entry: raw=%s err=%v", string(raw), err)
		}
		// Matching Ack deletes entry.
		if err := svc.AckPendingAcceptedCall(ctx, "u_a", "sess_1", "call_123"); err != nil {
			t.Fatalf("Ack match err: %v", err)
		}
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_1"); err != nil || len(raw) != 0 {
			t.Fatalf("expected entry deleted after matching Ack, got raw=%s err=%v", string(raw), err)
		}

		// Completed meeting entry is auto-deleted by Peek and returns nil.
		svc.storePendingAcceptedCall(ctx, "u_a", "sess_2", map[string]any{
			"session": map[string]any{"callID": "call_old", "meetingID": "m_done"},
		})
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_2"); err != nil || len(raw) != 0 {
			t.Fatalf("expected completed meeting pending entry cleaned, got raw=%s err=%v", string(raw), err)
		}
		meetings.meetings["m_done"].Status = model.MeetingStatusInProgress
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_2"); err != nil || len(raw) != 0 {
			t.Fatalf("expected stale entry deleted from store, got raw=%s err=%v", string(raw), err)
		}
		// ClearPendingAcceptedCallForMeeting removes matching meeting entry.
		svc.storePendingAcceptedCall(ctx, "u_a", "sess_3", map[string]any{
			"session": map[string]any{"callID": "call_live", "meetingID": "m_live"},
		})
		if err := svc.ClearPendingAcceptedCallForMeeting(ctx, "u_a", "sess_3", "m_live"); err != nil {
			t.Fatalf("Clear matching meeting err: %v", err)
		}
		if raw, err := svc.PeekPendingAcceptedCall(ctx, "u_a", "sess_3"); err != nil || len(raw) != 0 {
			t.Fatalf("expected matching meeting pending entry cleared, got raw=%s err=%v", string(raw), err)
		}
	}

	t.Run("Redis", func(t *testing.T) { runCase(t, true) })
	t.Run("InMemory", func(t *testing.T) { runCase(t, false) })
}

func TestWebhookParticipantLeftUsesAtomicIdleMarker(t *testing.T) {
	_, rdb := startMiniRedis(t)
	ctx := context.Background()
	hub := events.NewHub(rdb)
	svc := NewService(Options{Redis: rdb, EventHub: hub})
	defer svc.Close()

	if err := hub.SetUserInMeeting(ctx, "u_1", "r_atomic"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID: "evt_left_1", CreatedAt: 200, Event: "participant_left", RoomName: "r_atomic", ParticipantIdentity: "u_1",
	}); err != nil {
		t.Fatal(err)
	}
	state, roomID, err := hub.GetUserMeetingState(ctx, "u_1")
	if err != nil || state != events.MeetingPresenceConfirmedIdle || roomID != "" {
		t.Fatalf("after participant_left state = (%v, %q, %v), want ConfirmedIdle", state, roomID, err)
	}
}

func TestHandleLiveKitWebhookEvent_RejectsParticipantJoinedForMissingOrCompletedMeeting(t *testing.T) {
	_, rdb := startMiniRedis(t)
	ctx := context.Background()
	hub := events.NewHub(rdb)
	meetings := &fakeCallMeetings{
		meetings: map[string]*model.MeetingInfo{
			"m_completed": {MeetingID: "m_completed", Status: model.MeetingStatusCompleted},
			"m_active":    {MeetingID: "m_active", Status: model.MeetingStatusInProgress},
			"m_scheduled": {MeetingID: "m_scheduled", Status: model.MeetingStatusScheduled},
		},
	}
	svc := NewService(Options{
		Redis:    rdb,
		EventHub: hub,
		Meetings: meetings,
	})
	defer svc.Close()

	// 1. Nonexistent meeting room must NOT write back in_meeting presence.
	resp, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt_missing_1",
		CreatedAt:           300,
		Event:               "participant_joined",
		RoomName:            "m_missing",
		ParticipantIdentity: "u_ghost",
	})
	if err != nil || !resp.Handled {
		t.Fatalf("participant_joined for missing meeting = (%+v, %v), want Handled=true err=nil", resp, err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_ghost"); mID != "" {
		t.Fatalf("expected missing meeting participant_joined ignored, got in_meeting=%q", mID)
	}

	// 2. Completed meeting room must NOT write back in_meeting presence on late/replayed webhook.
	resp, err = svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt_completed_1",
		CreatedAt:           301,
		Event:               "participant_joined",
		RoomName:            "m_completed",
		ParticipantIdentity: "u_late",
	})
	if err != nil || !resp.Handled {
		t.Fatalf("participant_joined for completed meeting = (%+v, %v), want Handled=true err=nil", resp, err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_late"); mID != "" {
		t.Fatalf("expected completed meeting participant_joined ignored, got in_meeting=%q", mID)
	}

	// 3. Active (In-Progress) and Scheduled meetings legitimately mark user in_meeting.
	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt_active_1",
		CreatedAt:           302,
		Event:               "participant_joined",
		RoomName:            "m_active",
		ParticipantIdentity: "u_active",
	}); err != nil {
		t.Fatalf("participant_joined for active meeting failed: %v", err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_active"); mID != "m_active" {
		t.Fatalf("expected u_active in_meeting m_active, got %q", mID)
	}

	if _, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt_sched_1",
		CreatedAt:           303,
		Event:               "participant_joined",
		RoomName:            "m_scheduled",
		ParticipantIdentity: "u_sched",
	}); err != nil {
		t.Fatalf("participant_joined for scheduled meeting failed: %v", err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_sched"); mID != "m_scheduled" {
		t.Fatalf("expected u_sched in_meeting m_scheduled, got %q", mID)
	}
}

func TestDirectCallAllowedWhenBothUsersInGuildVoiceChannels(t *testing.T) {
	_, rdb := startMiniRedis(t)
	ctx := context.Background()
	hub := events.NewHub(rdb)
	meetings := &fakeCallMeetings{meetings: make(map[string]*model.MeetingInfo)}
	users := &fakeCallUsers{users: map[string]*model.User{
		"u_alice": {UserID: "u_alice", Nickname: "Alice"},
		"u_bob":   {UserID: "u_bob", Nickname: "Bob"},
	}}
	vcRoomA := model.FormatGuildVoiceRoomName("10000001", "ch_vc_1")
	vcRoomB := model.FormatGuildVoiceRoomName("10000001", "ch_vc_2")
	rtc := &fakeCallRTC{
		rooms: []*lklivekit.Room{
			{Name: vcRoomA, NumParticipants: 1},
			{Name: vcRoomB, NumParticipants: 1},
		},
		participantsByRoom: map[string][]*lklivekit.ParticipantInfo{
			vcRoomA: {{Identity: "u_alice"}},
			vcRoomB: {{Identity: "u_bob"}},
		},
	}
	creator := &fakeCallMeetingCreator{meetings: meetings, rtc: rtc}
	svc := NewService(Options{
		Redis:          rdb,
		EventHub:       hub,
		Meetings:       meetings,
		Users:          users,
		MeetingCreator: creator,
		RTC:            rtc,
	})
	defer svc.Close()

	// 1. LiveKit webhook for a guild voice room must NOT mark user in_meeting.
	if resp, err := svc.HandleLiveKitWebhookEvent(ctx, &dto.LiveKitWebhookEventReq{
		EventID:             "evt_guild_vc_1",
		CreatedAt:           500,
		Event:               "participant_joined",
		RoomName:            vcRoomA,
		ParticipantIdentity: "u_alice",
	}); err != nil || !resp.Handled {
		t.Fatalf("guild voice webhook = (%+v, %v), want Handled=true err=nil", resp, err)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_alice"); mID != "" {
		t.Fatalf("expected guild voice webhook not to set in_meeting, got %q", mID)
	}

	// 2. Even if stale presence cache somehow holds a guild voice room, StartCall + AcceptCall succeed
	//    while both caller and callee remain in guild voice channels.
	if err := hub.SetUserInMeeting(ctx, "u_bob", vcRoomB); err != nil {
		t.Fatal(err)
	}
	startResp, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeDirect,
		MediaType:    dto.CallMediaAudio,
	})
	if err != nil {
		t.Fatalf("StartCall while both users in guild voice channels failed: %v", err)
	}
	if startResp == nil || startResp.Session.CallID == "" {
		t.Fatalf("unexpected StartCall resp: %+v", startResp)
	}
	if got := rtc.getParticipantCalls.Load(); got != 0 {
		t.Fatalf("expected guild voice rooms to be skipped without GetParticipantUserIDs RPCs, got %d", got)
	}
	if mID, _ := hub.GetUserInMeeting(ctx, "u_bob"); mID != "" {
		t.Fatalf("expected stale guild voice in_meeting cache cleared for u_bob, got %q", mID)
	}

	accResp, err := svc.AcceptCall(ctx, &dto.AcceptCallReq{
		CalleeUserID: "u_bob",
		CallID:       startResp.Session.CallID,
	})
	if err != nil {
		t.Fatalf("AcceptCall while both users still in guild voice channels failed: %v", err)
	}
	if accResp == nil || accResp.LiveKit == nil || accResp.LiveKit.MeetingID == "" {
		t.Fatalf("unexpected AcceptCall resp: %+v", accResp)
	}

	// 3. When callee is in a real meeting room alongside guild voice rooms, StartCall MUST still fail with ErrCallBusy.
	_ = hub.ClearUserInMeeting(ctx, "u_alice", "")
	_ = hub.ClearUserInMeeting(ctx, "u_bob", "")
	_ = hub.ClearUserInMeetingIdle(ctx, "u_alice")
	_ = hub.ClearUserInMeetingIdle(ctx, "u_bob")
	rtc.mu.Lock()
	rtc.rooms = append(rtc.rooms, &lklivekit.Room{Name: "900000001", NumParticipants: 1})
	rtc.participantsByRoom["900000001"] = []*lklivekit.ParticipantInfo{{Identity: "u_bob"}}
	rtc.mu.Unlock()
	if _, err := svc.StartCall(ctx, &dto.StartCallReq{
		CallerUserID: "u_alice",
		CalleeUserID: "u_bob",
		Mode:         dto.CallModeDirect,
		MediaType:    dto.CallMediaAudio,
	}); !errs.IsCode(err, errs.CallBusyError) {
		t.Fatalf("expected ErrCallBusy when callee is in real meeting 900000001, got %v", err)
	}
}

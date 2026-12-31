// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dm

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/repo/store"
)

type stubPresenceRedis struct {
	goredis.UniversalClient
	onlineUsers map[string]bool
}

type stubPresencePipeline struct {
	goredis.Pipeliner
	onlineUsers map[string]bool
}

func (s *stubPresenceRedis) Pipeline() goredis.Pipeliner {
	return &stubPresencePipeline{onlineUsers: s.onlineUsers}
}

func (s *stubPresenceRedis) EvalSha(context.Context, string, []string, ...any) *goredis.Cmd {
	return goredis.NewCmdResult(int64(1), nil)
}

func (p *stubPresencePipeline) HGetAll(_ context.Context, key string) *goredis.MapStringStringCmd {
	for uid, on := range p.onlineUsers {
		if on && key == "om:presence:conns:"+uid {
			raw := fmt.Sprintf(`{"manualState":"online","updatedMs":%d}`, time.Now().UnixMilli())
			return goredis.NewMapStringStringResult(map[string]string{"c1": raw}, nil)
		}
	}
	return goredis.NewMapStringStringResult(map[string]string{}, nil)
}

func (p *stubPresencePipeline) Get(context.Context, string) *goredis.StringCmd {
	return goredis.NewStringResult("", goredis.Nil)
}

func (p *stubPresencePipeline) Exec(context.Context) ([]goredis.Cmder, error) {
	return nil, nil
}

type stubDmUsers struct {
	users map[string]*model.User
}

func (s *stubDmUsers) Create(context.Context, []*model.User) error { return nil }
func (s *stubDmUsers) FindByUserIDs(_ context.Context, ids []string) ([]*model.User, error) {
	var out []*model.User
	for _, id := range ids {
		if u, ok := s.users[id]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}
func (s *stubDmUsers) FindWithError(ctx context.Context, ids []string) ([]*model.User, error) {
	return s.FindByUserIDs(ctx, ids)
}
func (s *stubDmUsers) GetByAccount(context.Context, string) (*model.User, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubDmUsers) FindByAccounts(context.Context, []string) ([]*model.User, error) {
	return nil, nil
}
func (s *stubDmUsers) TakeByExactIdentifier(context.Context, string) (*model.User, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubDmUsers) SearchByPrefix(context.Context, string, string, []string, int64, int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}
func (s *stubDmUsers) ListAll(context.Context, string, int64, int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}
func (s *stubDmUsers) UpdateProfile(context.Context, string, string, map[string]any) error { return nil }
func (s *stubDmUsers) UpdatePassword(context.Context, string, string, string) (int64, error) {
	return 1, nil
}
func (s *stubDmUsers) IncrementAuthEpoch(context.Context, string, string) (int64, error) { return 1, nil }
func (s *stubDmUsers) UpdateStatusAndBumpEpoch(context.Context, string, string, int32) (int64, error) {
	return 1, nil
}
func (s *stubDmUsers) NextUserID(context.Context) (string, error) { return "10099", nil }

type stubDmContacts struct {
	rels          map[[2]string]*model.ContactRelation
	depts         map[string][]*model.UserDepartmentMember
	orgDepts      []*model.OrgDepartment
	orgVisibility string
}

func (s *stubDmContacts) ListDepartments(context.Context) ([]*model.OrgDepartment, int64, error) {
	return s.orgDepts, 0, nil
}
func (s *stubDmContacts) GetDepartment(context.Context, string) (*model.OrgDepartment, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubDmContacts) UpsertDepartment(context.Context, *model.OrgDepartment) error { return nil }
func (s *stubDmContacts) EnsureDepartmentPath(context.Context, string) ([]*model.OrgDepartment, error) {
	return nil, nil
}
func (s *stubDmContacts) SetUserDepartments(context.Context, string, []string, bool) error {
	return nil
}
func (s *stubDmContacts) ListDepartmentMembers(context.Context, string, int64, int64) ([]*model.UserDepartmentMember, int64, error) {
	return nil, 0, nil
}
func (s *stubDmContacts) ListAllDepartmentMembers(context.Context) ([]*model.UserDepartmentMember, error) {
	return nil, nil
}
func (s *stubDmContacts) ListUserDepartments(_ context.Context, userID string) ([]*model.UserDepartmentMember, error) {
	if s.depts == nil {
		return nil, nil
	}
	return s.depts[userID], nil
}
func (s *stubDmContacts) ListUsersDepartments(context.Context, []string) (map[string][]*model.UserDepartmentMember, error) {
	return nil, nil
}
func (s *stubDmContacts) ReplaceOrgSnapshot(context.Context, []*model.OrgDepartment, []*model.UserDepartmentMember, int64) (int64, error) {
	return 0, nil
}
func (s *stubDmContacts) BumpOrgTreeVersion(context.Context, int64) (int64, error) { return 0, nil }
func (s *stubDmContacts) GetOrgTreeMemberCounts(context.Context) (bool, error)     { return false, nil }
func (s *stubDmContacts) SetOrgTreeMemberCounts(context.Context, bool) error       { return nil }
func (s *stubDmContacts) GetCrossDepartmentProfileDetails(context.Context) (bool, error) {
	return true, nil
}
func (s *stubDmContacts) SetCrossDepartmentProfileDetails(context.Context, bool) error { return nil }
func (s *stubDmContacts) GetOrgMemberVisibility(context.Context) (string, error) {
	if s.orgVisibility != "" {
		return s.orgVisibility, nil
	}
	return "all", nil
}
func (s *stubDmContacts) SetOrgMemberVisibility(context.Context, string) error         { return nil }
func (s *stubDmContacts) GetOrgCode(context.Context) (string, error)                   { return "O00001", nil }
func (s *stubDmContacts) EnsureOrgCode(context.Context) (string, error)                { return "O00001", nil }
func (s *stubDmContacts) AllocateDeptCode(context.Context) (string, error)             { return "D00001", nil }
func (s *stubDmContacts) AllocateEmployeeNo(context.Context) (string, error)           { return "E00001", nil }
func (s *stubDmContacts) CreateEmployeeRecord(context.Context, *model.OrgEmployeeRecord) error {
	return nil
}
func (s *stubDmContacts) UpdateActiveEmployeeRecord(context.Context, string, string, string, []string) error {
	return nil
}
func (s *stubDmContacts) MarkEmployeeRecordRemoved(context.Context, string, int64, string, string, string, []string) (int64, error) {
	return 0, nil
}
func (s *stubDmContacts) ListUserEmployeeRecords(context.Context, string) ([]*model.OrgEmployeeRecord, error) {
	return nil, nil
}
func (s *stubDmContacts) ListAllEmployeeRecords(context.Context) ([]*model.OrgEmployeeRecord, error) {
	return nil, nil
}
func (s *stubDmContacts) ListRelations(context.Context, string, int64) ([]*model.ContactRelation, error) {
	return nil, nil
}
func (s *stubDmContacts) GetRelation(_ context.Context, owner, target string) (*model.ContactRelation, error) {
	if r, ok := s.rels[[2]string{owner, target}]; ok {
		cp := *r
		return &cp, nil
	}
	return nil, errs.ErrRecordNotFound
}
func (s *stubDmContacts) EnsurePersonalContact(context.Context, string, string) (*model.ContactRelation, error) {
	return nil, nil
}
func (s *stubDmContacts) UpsertRelation(context.Context, *model.ContactRelation) error { return nil }
func (s *stubDmContacts) RemoveRelation(context.Context, string, string) error         { return nil }
func (s *stubDmContacts) IsBlocked(_ context.Context, owner, target string) (bool, error) {
	r, ok := s.rels[[2]string{owner, target}]
	return ok && r != nil && r.IsBlocked, nil
}
func (s *stubDmContacts) FindUsersBlockingViewer(_ context.Context, owners []string, viewer string) (map[string]bool, error) {
	out := make(map[string]bool)
	for _, owner := range owners {
		if r, ok := s.rels[[2]string{owner, viewer}]; ok && r != nil && r.IsBlocked {
			out[owner] = true
		}
	}
	return out, nil
}
func (s *stubDmContacts) ListGroups(context.Context, string) ([]*model.ContactGroup, error) {
	return nil, nil
}
func (s *stubDmContacts) UpsertGroup(context.Context, *model.ContactGroup) error { return nil }
func (s *stubDmContacts) DeleteGroup(context.Context, string, string) error     { return nil }
func (s *stubDmContacts) CreateRequest(context.Context, *model.ContactRequest) error {
	return nil
}
func (s *stubDmContacts) GetRequest(context.Context, string) (*model.ContactRequest, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubDmContacts) FindPendingRequest(context.Context, string, string) (*model.ContactRequest, error) {
	return nil, nil
}
func (s *stubDmContacts) UpdateRequestStatus(context.Context, string, int32, int32, int64) (bool, error) {
	return true, nil
}
func (s *stubDmContacts) ListRequests(context.Context, string, int64) ([]*model.ContactRequest, error) {
	return nil, nil
}

func assertExactDmJSONKeys(t *testing.T, label string, v any, wantKeys []string) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(m))
	for k := range m {
		got = append(got, k)
	}
	slices.Sort(got)
	want := append([]string(nil), wantKeys...)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s JSON keys = %v, want %v (raw=%s)", label, got, want, raw)
	}
}

func TestDirectMessageLifecycleBlocklistGuildPrivacyAndDTOContract(t *testing.T) {
	ctx := context.Background()
	users := &stubDmUsers{
		users: map[string]*model.User{
			"10000": {UserID: "10000", Account: "10000", Nickname: "Alice", Signature: "Ready"},
			"10001": {UserID: "10001", Account: "10001", Nickname: "Bob", Signature: "In Game"},
			"10002": {UserID: "10002", Account: "10002", Nickname: "Carol"},
			"10003": {UserID: "10003", Account: "10003", Nickname: "ColleagueDan"},
		},
	}
	contacts := &stubDmContacts{
		rels:  make(map[[2]string]*model.ContactRelation),
		depts: make(map[string][]*model.UserDepartmentMember),
	}
	guilds := store.NewMemoryGuildDB()
	presRDB := &stubPresenceRedis{
		onlineUsers: map[string]bool{
			"10001": true,
			"10003": true,
		},
	}
	svc := NewService(Options{
		Users:    users,
		Contacts: contacts,
		Guilds:   guilds,
		EventHub: events.NewHub(presRDB),
	})

	// 0. Pure strangers with ZERO shared guilds (neither friends nor org colleagues):
	// BOTH OpenThread(!closed) and Send MUST fail with DmBlockedByPrivacyError (320006)!
	if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
	}); !errs.IsCode(err, errs.DmBlockedByPrivacyError) {
		t.Fatalf("expected OpenThread rejected for no-shared-guild strangers (320006), got %v", err)
	}
	if _, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
		Content:        "纯陌生人无共同服务器私信",
	}); !errs.IsCode(err, errs.DmBlockedByPrivacyError) {
		t.Fatalf("expected Send rejected for no-shared-guild strangers (320006), got %v", err)
	}

	// Same-org colleagues (`ListUserDepartments` non-empty for both) can DM without sharing a guild when visibility is "all"!
	contacts.depts["10000"] = []*model.UserDepartmentMember{{DeptID: "dept_rd", UserID: "10000"}}
	contacts.depts["10003"] = []*model.UserDepartmentMember{{DeptID: "dept_qa", UserID: "10003"}}
	if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10000",
		PeerUserID:     "10003",
	}); err != nil {
		t.Fatalf("expected same-org colleagues allowed to open DM thread without shared guild, got %v", err)
	}

	// Under own_dept visibility fence, cross-department colleagues cannot DM or probe presence without shared dept/friend/guild!
	contacts.orgVisibility = model.OrgMemberVisibilityOwnDept
	contacts.orgDepts = []*model.OrgDepartment{
		{DeptID: "dept_rd", Name: "R&D", MemberVisibility: model.OrgMemberVisibilityOwnDept},
		{DeptID: "dept_qa", Name: "QA", MemberVisibility: model.OrgMemberVisibilityOwnDept},
	}
	if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10000",
		PeerUserID:     "10003",
	}); !errs.IsCode(err, errs.DmBlockedByPrivacyError) {
		t.Fatalf("expected cross-dept OpenThread rejected under own_dept fence (320006), got %v", err)
	}
	// Same-department colleagues remain allowed under own_dept fence.
	contacts.depts["10003"] = []*model.UserDepartmentMember{{DeptID: "dept_rd", UserID: "10003"}}
	if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10000",
		PeerUserID:     "10003",
	}); err != nil {
		t.Fatalf("expected same-dept colleagues allowed under own_dept fence, got %v", err)
	}
	contacts.orgVisibility = "all"
	contacts.orgDepts = nil

	// Make 10000 and 10001 accepted friends so they can DM.
	contacts.rels[[2]string{"10000", "10001"}] = &model.ContactRelation{
		OwnerUserID:  "10000",
		TargetUserID: "10001",
		SourceType:   model.ContactSourcePersonalAdd,
	}

	// 1. OpenThread + Send + DTO JSON contract verification.
	opened, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
	})
	if err != nil {
		t.Fatalf("OpenThread failed: %v", err)
	}
	assertExactDmJSONKeys(t, "DmThreadDto", opened.Thread, []string{
		"threadId", "peerUserId", "peerNickname", "peerSignature", "isSystem", "systemBadge",
		"online", "lastSeq", "lastPreview", "lastMsgAtMs", "lastReadSeq", "unreadCount",
	})

	sent1, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
		ClientMsgID:    "dm-idemp-1",
		Kind:           "text",
		Content:        "在吗？一起开黑吗",
	})
	if err != nil {
		t.Fatalf("Send DM 1 failed: %v", err)
	}
	assertExactDmJSONKeys(t, "DmMessageDto", sent1.Message, []string{
		"messageId", "threadId", "seq", "senderUserId", "senderNickname", "kind", "content",
		"inviteGuildId", "inviteChannelId", "inviteChannelName", "replyToId", "replyPreview",
		"reactions", "createdAtMs",
	})
	if sent1.Thread.UnreadCount != 0 || sent1.Message.Seq != 1 {
		t.Fatalf("sender thread unread=%d seq=%d, want 0 and 1", sent1.Thread.UnreadCount, sent1.Message.Seq)
	}

	// Recipient lists open threads -> sees unreadCount = 1; after OpenThread(markReadSeq=1), unreadCount = 0.
	bobThreads, err := svc.ListThreads(ctx, &dto.ListDmThreadsReq{OperatorUserID: "10001"})
	if err != nil || len(bobThreads.Threads) != 1 || bobThreads.Threads[0].UnreadCount != 1 {
		t.Fatalf("recipient ListThreads = %+v err=%v, want 1 thread with unreadCount=1", bobThreads, err)
	}
	readSeq := int64(1)
	readResp, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10001",
		PeerUserID:     "10000",
		MarkReadSeq:    &readSeq,
	})
	if err != nil || readResp.Thread.UnreadCount != 0 || readResp.Thread.LastReadSeq != 1 {
		t.Fatalf("markReadSeq failed: %+v err=%v", readResp, err)
	}

	// 2. Outsider 10002 cannot read 10000<->10001 DM history.
	if _, err := svc.History(ctx, &dto.DmHistoryReq{
		OperatorUserID: "10002",
		ThreadID:       sent1.Thread.ThreadID,
	}); !errs.IsCode(err, errs.NoPermissionError) {
		t.Fatalf("expected outsider rejected from DM history, got %v", err)
	}
	hist, err := svc.History(ctx, &dto.DmHistoryReq{
		OperatorUserID: "10001",
		ThreadID:       sent1.Thread.ThreadID,
	})
	if err != nil || len(hist.Messages) != 1 || hist.Messages[0].Content != "在吗？一起开黑吗" {
		t.Fatalf("DM History failed: %+v err=%v", hist, err)
	}

	// 3. Blocklist check (`ContactDB.IsBlocked`) -> BOTH OpenThread(!closed) and Send fail with 320006,
	// and ListThreads masks blocked peer's `online` state to false!
	contacts.rels[[2]string{"10001", "10000"}] = &model.ContactRelation{
		OwnerUserID:  "10001",
		TargetUserID: "10000",
		SourceType:   model.ContactSourceBlockOnly,
		IsBlocked:    true,
	}
	if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
	}); !errs.IsCode(err, errs.DmBlockedByPrivacyError) {
		t.Fatalf("expected OpenThread rejected when blocked (320006), got %v", err)
	}
	if _, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
		Content:        "被拉黑后发消息",
	}); !errs.IsCode(err, errs.DmBlockedByPrivacyError) {
		t.Fatalf("expected DmBlockedByPrivacyError (320006) when blocked, got %v", err)
	}
	aliceThreadsBlocked, err := svc.ListThreads(ctx, &dto.ListDmThreadsReq{OperatorUserID: "10000"})
	if err != nil || len(aliceThreadsBlocked.Threads) != 2 {
		t.Fatalf("expected 2 open threads in ListThreads, got %+v err=%v", aliceThreadsBlocked, err)
	}
	for _, th := range aliceThreadsBlocked.Threads {
		if th.PeerUserID == "10001" && th.Online {
			t.Fatalf("expected blocked peer 10001 online=false in ListThreads, got %+v", th)
		}
		if th.PeerUserID == "10003" && !th.Online {
			t.Fatalf("expected unblocked online colleague 10003 online=true in ListThreads, got %+v", th)
		}
	}
	delete(contacts.rels, [2]string{"10001", "10000"})

	// 4. Guild stranger-DM toggle (`allowDirectMessages: false`) blocks non-friend guild member (320006) on OpenThread & Send,
	// while accepted friend relation overrides the guild toggle!
	_ = guilds.CreateGuildBundle(ctx, &model.Guild{GuildID: "88888888", Name: "Shared"}, nil, []*model.GuildChannel{
		{ChannelID: "vc_shared", GuildID: "88888888", Kind: model.ChannelKindVoice, Name: "战队语音"},
	}, &model.GuildMember{GuildID: "88888888", UserID: "10000"}, nil)
	_ = guilds.AddMember(ctx, &model.GuildMember{GuildID: "88888888", UserID: "10002"})
	_ = guilds.UpsertGuildPref(ctx, &model.GuildMemberPref{
		GuildID:             "88888888",
		UserID:              "10002",
		AllowDirectMessages: false,
	})
	if _, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{
		OperatorUserID: "10000",
		PeerUserID:     "10002",
	}); !errs.IsCode(err, errs.DmBlockedByPrivacyError) {
		t.Fatalf("expected OpenThread rejected when peer disabled guild DMs (320006), got %v", err)
	}
	if _, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10002",
		Content:        "陌生群友私信",
	}); !errs.IsCode(err, errs.DmBlockedByPrivacyError) {
		t.Fatalf("expected DmBlockedByPrivacyError (320006) when peer disabled guild DMs, got %v", err)
	}

	contacts.rels[[2]string{"10002", "10000"}] = &model.ContactRelation{
		OwnerUserID:  "10002",
		TargetUserID: "10000",
		SourceType:   model.ContactSourcePersonalAdd,
	}
	if _, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10002",
		Content:        "好友私信不受陌生人开关限制",
	}); err != nil {
		t.Fatalf("expected accepted friend allowed despite guild DM toggle, got %v", err)
	}

	// 5. P2: Non-member of private guild 77777777 cannot probe `inviteChannelName` via DM voice_invite!
	_ = guilds.CreateGuildBundle(ctx, &model.Guild{GuildID: "77777777", Name: "SecretGuild"}, nil, []*model.GuildChannel{
		{ChannelID: "vc_secret", GuildID: "77777777", Kind: model.ChannelKindVoice, Name: "机密作战室"},
	}, &model.GuildMember{GuildID: "77777777", UserID: "10002"}, nil)

	unauthInvite, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID:  "10000", // NOT a member of 77777777!
		PeerUserID:      "10001",
		Kind:            model.MessageKindVoiceInvite,
		Content:         "probing secret channel",
		InviteGuildID:   "77777777",
		InviteChannelID: "vc_secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	if unauthInvite.Message.InviteChannelName != "" {
		t.Fatalf("non-member leaked private channel name: %q", unauthInvite.Message.InviteChannelName)
	}

	authInvite, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID:  "10000", // IS a member of 88888888
		PeerUserID:      "10001",
		Kind:            model.MessageKindVoiceInvite,
		Content:         "valid invite",
		InviteGuildID:   "88888888",
		InviteChannelID: "vc_shared",
	})
	if err != nil || authInvite.Message.InviteChannelName != "战队语音" {
		t.Fatalf("expected member inviteChannelName resolved, got %+v err=%v", authInvite, err)
	}
}

func TestDmAvatarPropagationImageAndStickerMessages(t *testing.T) {
	ctx := context.Background()
	users := &stubDmUsers{
		users: map[string]*model.User{
			"10000": {UserID: "10000", Account: "10000", Nickname: "Alice", AvatarURL: "/media/m_alice_v1"},
			"10001": {UserID: "10001", Account: "10001", Nickname: "Bob", AvatarURL: "https://cdn.example.com/bob.png"},
		},
	}
	contacts := &stubDmContacts{
		rels: map[[2]string]*model.ContactRelation{
			{"10000", "10001"}: {OwnerUserID: "10000", TargetUserID: "10001", SourceType: model.ContactSourcePersonalAdd},
		},
	}
	svc := NewService(Options{Users: users, Contacts: contacts})

	// 1. OpenThread and ListThreads populate peerAvatarUrl.
	opened, err := svc.OpenThread(ctx, &dto.OpenDmThreadReq{OperatorUserID: "10000", PeerUserID: "10001"})
	if err != nil || opened.Thread.PeerAvatarURL != "https://cdn.example.com/bob.png" {
		t.Fatalf("expected peerAvatarUrl populated on OpenThread, got %+v err=%v", opened, err)
	}

	// 2. Image message (with optional empty caption, clamped dimensions) and preview summary.
	imgResp, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
		Kind:           model.MessageKindImage,
		ImageURL:       "/media/m_pic_1",
		ImageWidth:     99999,
		ImageHeight:    -5,
	})
	if err != nil {
		t.Fatalf("DM Send image failed: %v", err)
	}
	if imgResp.Message.Kind != model.MessageKindImage ||
		imgResp.Message.ImageURL != "/media/m_pic_1" ||
		imgResp.Message.ImageWidth != 8192 ||
		imgResp.Message.ImageHeight != 0 ||
		imgResp.Message.SenderAvatarURL != "/media/m_alice_v1" ||
		imgResp.Thread.LastPreview != "[图片]" {
		t.Fatalf("unexpected DM image message response: %+v", imgResp)
	}

	// Invalid image URL rejected.
	if _, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
		Kind:           model.MessageKindImage,
		ImageURL:       "javascript:alert(1)",
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ErrArgs for invalid DM imageUrl, got %v", err)
	}

	// 3. Sticker message validation and preview summary.
	if _, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
		Kind:           model.MessageKindSticker,
		Content:        "   ",
	}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ErrArgs for empty DM sticker key, got %v", err)
	}
	stickerResp, err := svc.Send(ctx, &dto.DmSendReq{
		OperatorUserID: "10000",
		PeerUserID:     "10001",
		Kind:           model.MessageKindSticker,
		Content:        "fist_pump",
	})
	if err != nil || stickerResp.Message.Content != "fist_pump" || stickerResp.Thread.LastPreview != "[动态表情]" {
		t.Fatalf("unexpected DM sticker response: %+v err=%v", stickerResp, err)
	}

	// 4. Updating Alice's avatar overlays immediately on DM History!
	users.users["10000"].AvatarURL = "/media/m_alice_v2"
	hist, err := svc.History(ctx, &dto.DmHistoryReq{OperatorUserID: "10001", ThreadID: opened.Thread.ThreadID})
	if err != nil || len(hist.Messages) != 2 {
		t.Fatalf("DM History failed: %+v err=%v", hist, err)
	}
	for _, m := range hist.Messages {
		if m.SenderAvatarURL != "/media/m_alice_v2" {
			t.Fatalf("expected live overlaid senderAvatarUrl=/media/m_alice_v2 on historical DM, got %+v", m)
		}
	}
}

// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func indexKeySignature(keys any) string {
	doc, ok := keys.(bson.D)
	if !ok {
		return fmt.Sprintf("%v", keys)
	}
	parts := make([]string, 0, len(doc))
	for _, elem := range doc {
		parts = append(parts, fmt.Sprintf("%s:%v", elem.Key, elem.Value))
	}
	return strings.Join(parts, ",")
}

func TestMongoIndexSpecifications(t *testing.T) {
	userIdx := UserIndexes()
	if len(userIdx) != 6 {
		t.Fatalf("UserIndexes len = %d, want 6", len(userIdx))
	}
	wantUserKeys := []string{
		"user_id:1",
		"account:1",
		"search_tokens:1,status:1",
		"primary_dept_ids:1,status:1",
		"employee_no:1",
		"email:1",
	}
	for i, want := range wantUserKeys {
		if got := indexKeySignature(userIdx[i].Keys); got != want {
			t.Fatalf("user index[%d] keys = %q, want %q", i, got, want)
		}
	}
	if userIdx[0].Options == nil || userIdx[0].Options.Unique == nil || !*userIdx[0].Options.Unique {
		t.Fatal("user_id index must be unique")
	}
	if userIdx[1].Options == nil || userIdx[1].Options.Unique == nil || !*userIdx[1].Options.Unique || userIdx[1].Options.PartialFilterExpression == nil {
		t.Fatal("account index must be unique with partialFilterExpression")
	}
	if userIdx[4].Options == nil || userIdx[4].Options.PartialFilterExpression == nil {
		t.Fatal("employee_no index must have partialFilterExpression")
	}
	if userIdx[5].Options == nil || userIdx[5].Options.PartialFilterExpression == nil {
		t.Fatal("email index must have partialFilterExpression")
	}

	meetIdx := MeetingIndexes()
	if len(meetIdx) != 4 {
		t.Fatalf("MeetingIndexes len = %d, want 4", len(meetIdx))
	}
	wantMeetKeys := []string{
		"meeting_id:1",
		"creator_user_id:1,status:1",
		"invitee_user_ids:1,status:1,scheduled_time:1",
		"status:1,scheduled_time:1",
	}
	for i, want := range wantMeetKeys {
		if got := indexKeySignature(meetIdx[i].Keys); got != want {
			t.Fatalf("meeting index[%d] keys = %q, want %q", i, got, want)
		}
	}
	if meetIdx[0].Options == nil || meetIdx[0].Options.Unique == nil || !*meetIdx[0].Options.Unique {
		t.Fatal("meeting_id index must be unique")
	}

	sessIdx := SessionIndexes()
	if len(sessIdx) != 6 {
		t.Fatalf("SessionIndexes len = %d, want 6", len(sessIdx))
	}
	if sessIdx[5].Options == nil || sessIdx[5].Options.ExpireAfterSeconds == nil || *sessIdx[5].Options.ExpireAfterSeconds != 604800 {
		t.Fatalf("user_sessions TTL = %v, want 604800", sessIdx[5].Options)
	}

	pushIdx := PushTokenIndexes()
	if len(pushIdx) != 3 {
		t.Fatalf("PushTokenIndexes len = %d, want 3", len(pushIdx))
	}
	if pushIdx[0].Options == nil || pushIdx[0].Options.Unique == nil || !*pushIdx[0].Options.Unique {
		t.Fatal("push device_id+provider index must be unique")
	}

	if len(OrgDepartmentIndexes()) != 3 ||
		len(UserDepartmentMemberIndexes()) != 2 ||
		len(ContactRelationIndexes()) != 3 ||
		len(ContactGroupIndexes()) != 2 ||
		len(ContactRequestIndexes()) != 5 ||
		len(OrgEmployeeRecordIndexes()) != 4 {
		t.Fatal("unexpected organization/contact index count")
	}

	if len(GuildIndexes()) != 3 ||
		len(GuildRoleIndexes()) != 2 ||
		len(GuildChannelIndexes()) != 2 ||
		len(GuildMemberIndexes()) != 2 ||
		len(GuildInviteIndexes()) != 2 ||
		len(GuildBanIndexes()) != 2 ||
		len(GuildMemberPrefIndexes()) != 2 ||
		len(GuildChannelPrefIndexes()) != 2 ||
		len(ChannelMessageIndexes()) != 5 ||
		len(MediaBlobIndexes()) != 1 ||
		len(DmThreadIndexes()) != 2 ||
		len(DmThreadMemberIndexes()) != 2 ||
		len(DmMessageIndexes()) != 4 {
		t.Fatal("unexpected guild/dm index count")
	}
	pending := DmMessageIndexes()[3]
	if indexKeySignature(pending.Keys) != "index_pending:1,message_id:1" || pending.Options == nil {
		t.Fatal("expected a pending DM index ordered by message ID")
	}
	filter, ok := pending.Options.PartialFilterExpression.(bson.M)
	if !ok || len(filter) != 1 || filter["index_pending"] != true {
		t.Fatal("pending DM index must contain only unacknowledged messages")
	}
	chanMsgIdx := ChannelMessageIndexes()
	wantChanMsgKeys := []string{
		"message_id:1",
		"guild_id:1,channel_id:1,seq:1",
		"guild_id:1,channel_id:1,pinned:1,seq:-1",
		"guild_id:1,deleted:1,created_at_ms:-1",
		"guild_id:1,channel_id:1,sender_user_id:1,client_msg_id:1",
	}
	for i, want := range wantChanMsgKeys {
		if got := indexKeySignature(chanMsgIdx[i].Keys); got != want {
			t.Fatalf("channel_message index[%d] keys = %q, want %q", i, got, want)
		}
	}
	if chanMsgIdx[4].Options == nil || chanMsgIdx[4].Options.Unique == nil || !*chanMsgIdx[4].Options.Unique || chanMsgIdx[4].Options.PartialFilterExpression == nil {
		t.Fatal("channel_message client_msg_id index must be unique with partialFilterExpression")
	}
	banIdx := GuildBanIndexes()
	if banIdx[0].Options == nil || banIdx[0].Options.Unique == nil || !*banIdx[0].Options.Unique {
		t.Fatal("guild_ban (guild_id, user_id) index must be unique")
	}
}

func TestTxRunnerFallbackAndErrorDetection(t *testing.T) {
	runner := NewTxRunner(nil)
	if err := runner.Transaction(context.Background(), nil); err != nil {
		t.Fatalf("nil fn returned err: %v", err)
	}

	called := false
	wantErr := errors.New("app validation error")
	err := runner.Transaction(context.Background(), func(ctx context.Context) error {
		called = true
		if ctx == nil {
			t.Fatal("expected non-nil ctx")
		}
		return wantErr
	})
	if !called || !errors.Is(err, wantErr) {
		t.Fatalf("got (called=%v, err=%v), want (true, %v)", called, err, wantErr)
	}

	// Standalone MongoDB error code 20 and message detection.
	standaloneCmdErr := mongo.CommandError{
		Code:    20,
		Name:    "IllegalOperation",
		Message: "Transaction numbers are only allowed on a replica set member or mongos",
	}
	if !isTransactionUnsupportedErr(standaloneCmdErr) {
		t.Fatal("expected CommandError 20 standalone message to be detected as tx-unsupported")
	}
	if isTransactionUnsupportedErr(errors.New("network timeout")) {
		t.Fatal("unrelated error must not be treated as tx-unsupported")
	}
	if isTransactionUnsupportedErr(mongo.CommandError{Code: 20, Message: "some unrelated illegal op"}) {
		t.Fatal("unrelated IllegalOperation must not be treated as tx-unsupported")
	}
}

func TestPrefixSearchFilterEscapingAndScoping(t *testing.T) {
	// Empty non-nil restrictUserIDs must short-circuit to empty result.
	if _, empty := buildPrefixSearchFilter("alice", "", []string{}); !empty {
		t.Fatal("expected empty=true for non-nil empty restrictUserIDs")
	}

	// Regex meta-characters must be escaped via regexp.QuoteMeta and lowercased.
	rawKW := "  Alice.(Test)+[1]?^$  "
	filter, empty := buildPrefixSearchFilter(rawKW, "dept_01", []string{"00000001", "00000001", "00000002"})
	if empty {
		t.Fatal("expected empty=false")
	}
	if filter["status"] != model.UserStatusActive {
		t.Fatalf("status filter = %v, want %d", filter["status"], model.UserStatusActive)
	}
	if filter["primary_dept_ids"] != "dept_01" {
		t.Fatalf("dept filter = %v, want dept_01", filter["primary_dept_ids"])
	}
	re, ok := filter["search_tokens"].(primitive.Regex)
	if !ok {
		t.Fatalf("search_tokens filter type = %T, want primitive.Regex", filter["search_tokens"])
	}
	wantPattern := "^" + regexp.QuoteMeta(strings.ToLower(strings.TrimSpace(rawKW)))
	if re.Pattern != wantPattern {
		t.Fatalf("regex pattern = %q, want %q", re.Pattern, wantPattern)
	}
	compiled := regexp.MustCompile(re.Pattern)
	if !compiled.MatchString("alice.(test)+[1]?^$suffix") || compiled.MatchString("aliceX(test)") {
		t.Fatalf("escaped regex %q failed literal matching semantics", re.Pattern)
	}

	uidFilter, ok := filter["user_id"].(bson.M)
	if !ok {
		t.Fatalf("expected user_id $in filter, got %T", filter["user_id"])
	}
	inList, _ := uidFilter["$in"].([]string)
	if !slices.Equal(inList, []string{"00000001", "00000002"}) {
		t.Fatalf("deduplicated restrictUserIDs = %v", inList)
	}
}

func TestUserIDParsingAndLegacyTokenFilter(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		ok   bool
	}{
		{"00000001", 1, true},
		{"10005", 10005, true},
		{"00000042", 42, true},
		{"", 0, false},
		{"alice", 0, false},
		{"-1", 0, false},
		{"100a", 0, false},
	}
	for _, tc := range cases {
		got, ok := parseNumericUserID(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("parseNumericUserID(%q) = (%d, %v), want (%d, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
	if got := formatUserIDSeq(10006); got != "00010006" {
		t.Fatalf("formatUserIDSeq(10006) = %q, want 00010006", got)
	}

	legacyFilter := LegacySearchTokenFilter()
	if _, hasExpr := legacyFilter["$expr"]; !hasExpr {
		t.Fatalf("LegacySearchTokenFilter missing $expr: %+v", legacyFilter)
	}

	listFilter := buildListAllFilter("user.1*")
	orClauses, ok := listFilter["$or"].([]bson.M)
	if !ok || len(orClauses) != 5 {
		t.Fatalf("unexpected ListAll $or clauses: %+v", listFilter)
	}
}

func TestMapMongoErrAndOrgPageHelpers(t *testing.T) {
	if err := mapMongoErr(mongo.ErrNoDocuments, "missing item"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("ErrNoDocuments mapped to %v, want ErrRecordNotFound", err)
	}
	dupErr := mongo.WriteException{
		WriteErrors: []mongo.WriteError{{Code: 11000, Message: "E11000 duplicate key error"}},
	}
	if err := mapMongoErr(dupErr, ""); !errors.Is(err, errs.ErrDuplicateKey) {
		t.Fatalf("duplicate key mapped to %v, want ErrDuplicateKey", err)
	}

	if got := orgPageNumber(0, 0); got != 1 {
		t.Fatalf("orgPageNumber(0, 0) = %d, want 1", got)
	}
	if got := orgPageNumber(5, 250); got != 3 {
		t.Fatalf("orgPageNumber(5, 250) = %d, want 3", got)
	}
	if got := orgPageNumber(2, 250); got != 2 {
		t.Fatalf("orgPageNumber(2, 250) = %d, want 2", got)
	}

	merged := mergeUserIDSet([]any{"u1", "u2"}, []string{"u3"}, []string{"u2"})
	slices.Sort(merged)
	if !slices.Equal(merged, []string{"u1", "u3"}) {
		t.Fatalf("mergeUserIDSet = %v, want [u1 u3]", merged)
	}

	userFilter := buildOrgUserPageFilter(OrgUserPageQuery{
		Scope:       "department",
		Department:  "dept_a",
		Search:      "eng+1",
		DraftTitles: map[string]string{"u1": "Senior Eng+1"},
	}, []string{"u1", "u2"}, true, nil)
	if _, hasOr := userFilter["$or"]; !hasOr {
		t.Fatalf("expected $or in userFilter: %+v", userFilter)
	}

	empFilter := buildOrgEmployeeRecordFilter(OrgEmployeeRecordQuery{
		UserID: "00000001",
		Status: "removed",
		Search: "E0001",
	})
	if empFilter["status"] != model.OrgEmployeeStatusRemoved || empFilter["user_id"] != "00000001" {
		t.Fatalf("unexpected empFilter: %+v", empFilter)
	}

	if deterministicDeptID("", "研发部") != deterministicDeptID("", " 研发部 ") {
		t.Fatal("deterministicDeptID should normalize outer whitespace")
	}
}

func TestPendingOrgWriteBSONLayout(t *testing.T) {
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte(`{"Version":123}`))
	_ = zw.Close()

	in := PendingOrgWrite{
		ID:   OrgWriteJournalDocID,
		Key:  "req-hash-1",
		Plan: gz.Bytes(),
	}
	raw, err := bson.Marshal(in)
	if err != nil {
		t.Fatalf("bson.Marshal PendingOrgWrite: %v", err)
	}
	var doc bson.M
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("bson.Unmarshal PendingOrgWrite: %v", err)
	}
	if doc["_id"] != "pending_org_write" || doc["key"] != "req-hash-1" {
		t.Fatalf("unexpected PendingOrgWrite BSON keys: %+v", doc)
	}
	var decoded PendingOrgWrite
	if err := bson.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("bson.Unmarshal back to struct: %v", err)
	}
	if decoded.ID != OrgWriteJournalDocID || decoded.Key != "req-hash-1" || !bytes.Equal(decoded.Plan, gz.Bytes()) {
		t.Fatalf("PendingOrgWrite roundtrip mismatch: %+v", decoded)
	}
}

func TestMongoIntegration(t *testing.T) {
	uri := strings.TrimSpace(os.Getenv("COHAVORA_TEST_MONGO_URI"))
	if uri == "" {
		t.Skip("COHAVORA_TEST_MONGO_URI is not set; skipping MongoDB integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("cohavora_test_%d", time.Now().UnixNano())
	client, err := NewClient(ctx, config.MongoConfig{
		URI:      uri,
		Database: dbName,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dropCancel()
		_ = client.Database().Drop(dropCtx)
		_ = client.Close(dropCtx)
	}()

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	userDB, err := NewUserDB(client.Database())
	if err != nil {
		t.Fatalf("NewUserDB failed: %v", err)
	}
	meetingDB, err := NewMeetingDB(client.Database())
	if err != nil {
		t.Fatalf("NewMeetingDB failed: %v", err)
	}
	sessionDB, err := NewSessionDB(client.Database())
	if err != nil {
		t.Fatalf("NewSessionDB failed: %v", err)
	}
	pushDB, err := NewPushTokenDB(client.Database())
	if err != nil {
		t.Fatalf("NewPushTokenDB failed: %v", err)
	}
	contactDB, err := NewContactMongo(client.Database())
	if err != nil {
		t.Fatalf("NewContactMongo failed: %v", err)
	}

	// Seed legacy user 10005 and verify NextUserID advances to 00010006 without adding user_id to search_tokens.
	if err := userDB.Create(ctx, []*model.User{{
		UserID:   "10005",
		Account:  "alice",
		Nickname: "张三",
		Status:   model.UserStatusActive,
	}}); err != nil {
		t.Fatalf("UserDB.Create failed: %v", err)
	}
	nextID, err := userDB.NextUserID(ctx)
	if err != nil {
		t.Fatalf("NextUserID failed: %v", err)
	}
	if nextID != "00010006" {
		t.Fatalf("NextUserID = %q, want 00010006", nextID)
	}

	gotUser, err := userDB.TakeByExactIdentifier(ctx, "alice")
	if err != nil {
		t.Fatalf("TakeByExactIdentifier failed: %v", err)
	}
	if slices.Contains(gotUser.SearchTokens, "10005") {
		t.Fatalf("user_id leaked into search_tokens: %v", gotUser.SearchTokens)
	}

	if err := userDB.Create(ctx, []*model.User{{UserID: "10005", Account: "dup"}}); !errors.Is(err, errs.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey, got %v", err)
	}

	txRunner := NewTxRunner(client)
	if err := txRunner.Transaction(ctx, func(txCtx context.Context) error {
		_, err := userDB.IncrementAuthEpoch(txCtx, "10005")
		return err
	}); err != nil {
		t.Fatalf("TxRunner.Transaction failed: %v", err)
	}

	if err := meetingDB.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     "000000001",
		Title:         "Standup",
		CreatorUserID: "10005",
		Status:        model.MeetingStatusScheduled,
	}}); err != nil {
		t.Fatalf("MeetingDB.Create failed: %v", err)
	}
	if _, err := meetingDB.TakeCatalog(ctx, "000000001"); err != nil {
		t.Fatalf("MeetingDB.TakeCatalog failed: %v", err)
	}

	_ = sessionDB
	_ = pushDB
	journal := contactDB.EnsureOrgJournal()
	if err := journal.SavePendingOrgWrite(ctx, "k1", []byte("gz")); err != nil {
		t.Fatalf("SavePendingOrgWrite failed: %v", err)
	}
	pending, err := journal.LoadPendingOrgWrite(ctx)
	if err != nil || pending == nil || pending.Key != "k1" {
		t.Fatalf("LoadPendingOrgWrite = (%+v, %v)", pending, err)
	}
	if err := journal.DeletePendingOrgWrite(ctx, "k1"); err != nil {
		t.Fatalf("DeletePendingOrgWrite failed: %v", err)
	}
	reader := NewOrgPageReader(client.Database())
	if _, err := reader.GetOrgOverview(ctx); err != nil {
		t.Fatalf("GetOrgOverview failed: %v", err)
	}
}

func TestStrictTxRunnerAndOrgFenceCASWithMockMongo(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	mt.Run("standalone_fails_closed_without_downgrade", func(mt *mtest.T) {
		client := &Client{client: mt.Client, database: mt.DB}
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "isWritablePrimary", Value: true},
			bson.E{Key: "maxWireVersion", Value: int32(17)},
		))
		if err := RequireTransactions(context.Background(), client); !errors.Is(err, ErrTransactionsUnsupported) {
			t.Fatalf("RequireTransactions standalone = %v, want ErrTransactionsUnsupported", err)
		}

		runner := NewTxRunner(client).(interface {
			TransactionStrict(context.Context, func(context.Context) error) error
			ReadSnapshot(context.Context, func(context.Context) error) error
		})
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "isWritablePrimary", Value: true},
			bson.E{Key: "maxWireVersion", Value: int32(17)},
		))
		called := false
		err := runner.TransactionStrict(context.Background(), func(context.Context) error {
			called = true
			return nil
		})
		if called || !errors.Is(err, ErrTransactionsUnsupported) {
			t.Fatalf("TransactionStrict standalone = (called=%v, err=%v), want (false, ErrTransactionsUnsupported)", called, err)
		}
		err = runner.ReadSnapshot(context.Background(), func(context.Context) error {
			called = true
			return nil
		})
		if called || !errors.Is(err, ErrTransactionsUnsupported) {
			t.Fatalf("ReadSnapshot standalone = (called=%v, err=%v), want (false, ErrTransactionsUnsupported)", called, err)
		}
	})

	mt.Run("replica_set_probe_succeeds", func(mt *mtest.T) {
		client := &Client{client: mt.Client, database: mt.DB}
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "isWritablePrimary", Value: true},
			bson.E{Key: "setName", Value: "rs0"},
		))
		if err := RequireTransactions(context.Background(), client); err != nil {
			t.Fatalf("RequireTransactions RS = %v, want nil", err)
		}
	})

	mt.Run("claim_org_write_fence_cas_and_supersede", func(mt *mtest.T) {
		cm := newContactCollections(mt.DB)
		ctx := context.Background()

		// 1. Version mismatch returns ErrOrgWriteSuperseded.
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.org_meta", mtest.FirstBatch, bson.D{
			{Key: "_id", Value: orgTreeMetaDocID},
			{Key: "version", Value: int64(11)},
			{Key: "write_epoch", Value: int64(4)},
		}))
		if _, err := cm.ClaimOrgWriteFence(ctx, 10, true, 12); !errors.Is(err, repo.ErrOrgWriteSuperseded) {
			t.Fatalf("expected ErrOrgWriteSuperseded on stale version, got %v", err)
		}

		// 2. MatchedCount == 0 on CAS update returns ErrOrgWriteSuperseded.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_meta", mtest.FirstBatch, bson.D{
				{Key: "_id", Value: orgTreeMetaDocID},
				{Key: "version", Value: int64(10)},
				{Key: "write_epoch", Value: int64(3)},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(0)}, bson.E{Key: "nModified", Value: int32(0)}),
		)
		if _, err := cm.ClaimOrgWriteFence(ctx, 10, true, 12); !errors.Is(err, repo.ErrOrgWriteSuperseded) {
			t.Fatalf("expected ErrOrgWriteSuperseded on CAS miss, got %v", err)
		}

		// 3. Matching version/epoch advances version and write_epoch.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_meta", mtest.FirstBatch, bson.D{
				{Key: "_id", Value: orgTreeMetaDocID},
				{Key: "version", Value: int64(10)},
				{Key: "write_epoch", Value: int64(3)},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}, bson.E{Key: "nModified", Value: int32(1)}),
		)
		ver, err := cm.ClaimOrgWriteFence(ctx, 10, true, 12)
		if err != nil || ver != 12 {
			t.Fatalf("ClaimOrgWriteFence = (%d, %v), want (12, nil)", ver, err)
		}
		updateEvt := mt.GetStartedEvent()
		// Pop FindOne -> inspect UpdateOne.
		for updateEvt != nil && updateEvt.CommandName != "update" {
			updateEvt = mt.GetStartedEvent()
		}
		if updateEvt == nil {
			t.Fatal("expected update command for ClaimOrgWriteFence")
		}
		rawCmd := updateEvt.Command.String()
		if !strings.Contains(rawCmd, "write_epoch") || !strings.Contains(rawCmd, "$inc") {
			t.Fatalf("expected write_epoch CAS and $inc in update command, got %s", rawCmd)
		}
	})

	mt.Run("replace_org_snapshot_fenced_diffs_only_changes", func(mt *mtest.T) {
		cm := newContactCollections(mt.DB)
		ctx := context.Background()

		// Identical departments and members -> zero BulkWrite commands issued.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_department", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "dept_code", Value: "D00001"},
				{Key: "name", Value: "Eng"},
				{Key: "ancestor_path", Value: "/"},
			}),
			mtest.CreateCursorResponse(0, "test.user_department_member", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "user_id", Value: "u1"},
				{Key: "is_leader", Value: true},
				{Key: "sort_order", Value: int32(0)},
			}),
		)
		err := cm.ReplaceOrgSnapshotFenced(ctx,
			[]*model.OrgDepartment{{DeptID: "d1", DeptCode: "D00001", Name: "Eng", AncestorPath: "/"}},
			[]*model.UserDepartmentMember{{DeptID: "d1", UserID: "u1", IsLeader: true, SortOrder: 0}},
			20,
		)
		if err != nil {
			t.Fatalf("ReplaceOrgSnapshotFenced unchanged failed: %v", err)
		}
		for evt := mt.GetStartedEvent(); evt != nil; evt = mt.GetStartedEvent() {
			if evt.CommandName == "update" || evt.CommandName == "delete" || evt.CommandName == "insert" {
				t.Fatalf("expected zero write commands for unchanged snapshot, got %s", evt.CommandName)
			}
		}

		// Member change (u1 removed, u2 added) -> emits 1 update and 1 delete on memberColl, 0 writes on deptColl.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_department", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "dept_code", Value: "D00001"},
				{Key: "name", Value: "Eng"},
				{Key: "ancestor_path", Value: "/"},
			}),
			mtest.CreateCursorResponse(0, "test.user_department_member", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "user_id", Value: "u1"},
				{Key: "is_leader", Value: true},
				{Key: "sort_order", Value: int32(0)},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}, bson.E{Key: "nModified", Value: int32(1)}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
		)
		err = cm.ReplaceOrgSnapshotFenced(ctx,
			[]*model.OrgDepartment{{DeptID: "d1", DeptCode: "D00001", Name: "Eng", AncestorPath: "/"}},
			[]*model.UserDepartmentMember{{DeptID: "d1", UserID: "u2", IsLeader: false, SortOrder: 1}},
			21,
		)
		if err != nil {
			t.Fatalf("ReplaceOrgSnapshotFenced diff failed: %v", err)
		}
	})
}

type stubTxRunner struct {
	calls int
}

func (s *stubTxRunner) Transaction(ctx context.Context, fn func(context.Context) error) error {
	s.calls++
	return fn(repo.MarkInTransaction(ctx))
}

func TestApplyMessageReaction(t *testing.T) {
	// Add first reaction to nil slice and verify idempotency.
	r := ApplyMessageReaction(nil, " 👍 ", " u1 ", true)
	if len(r) != 1 || r[0].Emoji != "👍" || !slices.Equal(r[0].UserIDs, []string{"u1"}) {
		t.Fatalf("unexpected initial reaction: %+v", r)
	}
	r = ApplyMessageReaction(r, "👍", "u1", true)
	if len(r) != 1 || !slices.Equal(r[0].UserIDs, []string{"u1"}) {
		t.Fatalf("duplicate add should be idempotent: %+v", r)
	}

	// Add second user & second emoji without mutating input slice.
	snapshot := []model.MessageReaction{{Emoji: "👍", UserIDs: []string{"u1"}}}
	r = ApplyMessageReaction(snapshot, "👍", "u2", true)
	if !slices.Equal(snapshot[0].UserIDs, []string{"u1"}) {
		t.Fatalf("input slice mutated: %+v", snapshot)
	}
	r = ApplyMessageReaction(r, "🎉", "u2", true)
	if len(r) != 2 || !slices.Equal(r[0].UserIDs, []string{"u1", "u2"}) || r[1].Emoji != "🎉" || !slices.Equal(r[1].UserIDs, []string{"u2"}) {
		t.Fatalf("unexpected multi-emoji reactions: %+v", r)
	}

	// Empty emoji or userID add is a no-op.
	rNoop := ApplyMessageReaction(r, "   ", "u3", true)
	if len(rNoop) != 2 {
		t.Fatalf("empty emoji add should be no-op: %+v", rNoop)
	}
	rNoop = ApplyMessageReaction(r, "🔥", "", true)
	if len(rNoop) != 2 {
		t.Fatalf("empty userID add should be no-op: %+v", rNoop)
	}

	// Remove one user keeps emoji; removing last user drops the emoji entry.
	r = ApplyMessageReaction(r, "👍", "u1", false)
	if len(r) != 2 || !slices.Equal(r[0].UserIDs, []string{"u2"}) {
		t.Fatalf("unexpected reactions after single removal: %+v", r)
	}
	r = ApplyMessageReaction(r, "👍", "u2", false)
	if len(r) != 1 || r[0].Emoji != "🎉" {
		t.Fatalf("expected empty emoji entry to be dropped: %+v", r)
	}
	r = ApplyMessageReaction(r, "🎉", "u2", false)
	if r == nil || len(r) != 0 {
		t.Fatalf("expected non-nil empty reactions slice, got %#v", r)
	}
}

func TestGuildAndDirectMessageDBWithTxAndCASWithMockMongo(t *testing.T) {
	spyNil := &stubTxRunner{}
	if _, err := NewGuildDBWithTx(nil, nil); !errs.ErrArgs.Is(err) {
		t.Fatalf("NewGuildDBWithTx(nil, nil) = %v, want ErrArgs", err)
	}
	if _, err := NewGuildDBWithTx(nil, spyNil); !errs.ErrArgs.Is(err) {
		t.Fatalf("NewGuildDBWithTx(nil, tx) = %v, want ErrArgs", err)
	}
	if _, err := NewDirectMessageDBWithTx(nil, nil); !errs.ErrArgs.Is(err) {
		t.Fatalf("NewDirectMessageDBWithTx(nil, nil) = %v, want ErrArgs", err)
	}
	if _, err := NewDirectMessageDBWithTx(nil, spyNil); !errs.ErrArgs.Is(err) {
		t.Fatalf("NewDirectMessageDBWithTx(nil, tx) = %v, want ErrArgs", err)
	}

	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	mt.Run("constructors_inject_tx_runner", func(mt *mtest.T) {
		spyTx := &stubTxRunner{}
		guildIdxResps := make([]bson.D, 10)
		for i := range guildIdxResps {
			guildIdxResps[i] = mtest.CreateSuccessResponse()
		}
		mt.AddMockResponses(guildIdxResps...)
		gdb, err := NewGuildDBWithTx(mt.DB, spyTx)
		if err != nil {
			mt.Fatalf("NewGuildDBWithTx failed: %v", err)
		}
		gm, ok := gdb.(*GuildMongo)
		if !ok {
			mt.Fatalf("expected *GuildMongo, got %T", gdb)
		}
		if gm.tx != spyTx {
			mt.Fatalf("expected injected tx runner, got %v", gm.tx)
		}

		mt.AddMockResponses(guildIdxResps...)
		gdbDefault, err := NewGuildDB(mt.DB)
		if err != nil {
			mt.Fatalf("NewGuildDB failed: %v", err)
		}
		if gmDef, ok := gdbDefault.(*GuildMongo); !ok || gmDef.tx != nil {
			mt.Fatalf("expected *GuildMongo with nil tx, got %T", gdbDefault)
		}

		dmIdxResps := []bson.D{
			mtest.CreateSuccessResponse(),
			mtest.CreateSuccessResponse(),
			mtest.CreateSuccessResponse(),
		}
		mt.AddMockResponses(dmIdxResps...)
		dmdb, err := NewDirectMessageDBWithTx(mt.DB, spyTx)
		if err != nil {
			mt.Fatalf("NewDirectMessageDBWithTx failed: %v", err)
		}
		dm, ok := dmdb.(*DirectMessageMongo)
		if !ok {
			mt.Fatalf("expected *DirectMessageMongo, got %T", dmdb)
		}
		if dm.tx != spyTx {
			mt.Fatalf("expected injected tx runner, got %v", dm.tx)
		}

		mt.AddMockResponses(dmIdxResps...)
		dmdbDefault, err := NewDirectMessageDB(mt.DB)
		if err != nil {
			mt.Fatalf("NewDirectMessageDB failed: %v", err)
		}
		if dmDef, ok := dmdbDefault.(*DirectMessageMongo); !ok || dmDef.tx != nil {
			mt.Fatalf("expected *DirectMessageMongo with nil tx, got %T", dmdbDefault)
		}
	})

	mt.Run("delete_channel_cascade_and_guild_delete_error_propagation", func(mt *mtest.T) {
		spyTx := &stubTxRunner{}
		gm := &GuildMongo{
			tx:             spyTx,
			guildColl:      mt.DB.Collection(guildCollectionName),
			roleColl:       mt.DB.Collection(guildRoleCollectionName),
			channelColl:    mt.DB.Collection(guildChannelCollectionName),
			memberColl:     mt.DB.Collection(guildMemberCollectionName),
			inviteColl:     mt.DB.Collection(guildInviteCollectionName),
			banColl:        mt.DB.Collection(guildBanCollectionName),
			guildPrefColl:  mt.DB.Collection(guildMemberPrefCollectionName),
			chanPrefColl:   mt.DB.Collection(guildChannelPrefCollectionName),
			channelMsgColl: mt.DB.Collection(channelMessageCollectionName),
			seqColl:        mt.DB.Collection(channelSeqCollectionName),
			mediaBlobColl:  mt.DB.Collection(mediaBlobCollectionName),
		}
		ctx := context.Background()

		// DeleteChannel must cascade across 5 collections inside TxRunner.
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(3)}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(2)}),
		)
		if err := gm.DeleteChannel(ctx, "g1", "c1"); err != nil {
			mt.Fatalf("DeleteChannel failed: %v", err)
		}
		if spyTx.calls != 1 {
			mt.Fatalf("expected 1 tx call for DeleteChannel, got %d", spyTx.calls)
		}
		var deletedColls []string
		for evt := mt.GetStartedEvent(); evt != nil; evt = mt.GetStartedEvent() {
			if evt.CommandName == "delete" {
				if col, ok := evt.Command.Lookup("delete").StringValueOK(); ok {
					deletedColls = append(deletedColls, col)
				}
			}
		}
		wantColls := []string{
			guildChannelCollectionName,
			guildChannelPrefCollectionName,
			channelMessageCollectionName,
			channelSeqCollectionName,
			guildInviteCollectionName,
		}
		if !slices.Equal(deletedColls, wantColls) {
			mt.Fatalf("DeleteChannel deleted collections = %v, want %v", deletedColls, wantColls)
		}

		// DeleteGuildCascade must propagate sub-collection DeleteMany errors instead of swallowing them.
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
			bson.D{
				{Key: "ok", Value: 0},
				{Key: "errmsg", Value: "simulated role delete failure"},
				{Key: "code", Value: int32(50)},
			},
		)
		if err := gm.DeleteGuildCascade(ctx, "g1"); err == nil {
			mt.Fatal("expected DeleteGuildCascade to return sub-collection DeleteMany error")
		}
		if spyTx.calls != 2 {
			mt.Fatalf("expected 2 tx calls after DeleteGuildCascade, got %d", spyTx.calls)
		}
	})

	mt.Run("dm_create_message_uses_tx_runner", func(mt *mtest.T) {
		ctx := context.Background()
		dmTx := &stubTxRunner{}
		dm := &DirectMessageMongo{
			tx:         dmTx,
			threadColl: mt.DB.Collection(dmThreadCollectionName),
			memberColl: mt.DB.Collection(dmThreadMemberCollectionName),
			msgColl:    mt.DB.Collection(dmMessageCollectionName),
			seqColl:    mt.DB.Collection(dmSeqCollectionName),
		}
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
			mtest.CreateSuccessResponse(bson.E{
				Key: "value",
				Value: bson.D{
					{Key: "thread_id", Value: "dm_u1_u2"},
					{Key: "last_seq", Value: int64(5)},
					{Key: "last_preview", Value: "hello"},
				},
			}),
		)
		th, err := dm.CreateDmMessageAndTouchThread(ctx, &model.DmMessage{
			ThreadID:    "dm_u1_u2",
			MessageID:   "m5",
			Seq:         5,
			CreatedAtMs: 12345,
		}, "hello")
		if err != nil || th == nil || th.LastSeq != 5 || dmTx.calls != 1 {
			mt.Fatalf("CreateDmMessageAndTouchThread = (%+v, %v, txCalls=%d)", th, err, dmTx.calls)
		}
	})

	mt.Run("filter_shared_guild_user_ids", func(mt *mtest.T) {
		gm := &GuildMongo{memberColl: mt.DB.Collection(guildMemberCollectionName)}
		ctx := context.Background()

		emptyGot, err := gm.FilterSharedGuildUserIDs(ctx, nil, []string{"u1"})
		if err != nil || len(emptyGot) != 0 {
			mt.Fatalf("expected empty map for empty guildIDs, got (%v, %v)", emptyGot, err)
		}
		emptyGot, err = gm.FilterSharedGuildUserIDs(ctx, []string{"g1"}, []string{"  "})
		if err != nil || len(emptyGot) != 0 {
			mt.Fatalf("expected empty map for blank candidateUserIDs, got (%v, %v)", emptyGot, err)
		}
		if evt := mt.GetStartedEvent(); evt != nil {
			mt.Fatalf("expected zero commands on empty inputs, got %s", evt.CommandName)
		}

		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "values", Value: bson.A{"u1", "u3"}}))
		got, err := gm.FilterSharedGuildUserIDs(ctx, []string{"g1", " g1 "}, []string{"u1", "u2", "u3", "u3"})
		if err != nil {
			mt.Fatalf("FilterSharedGuildUserIDs failed: %v", err)
		}
		if _, ok := got["u1"]; !ok {
			mt.Fatalf("expected u1 in shared guild set: %v", got)
		}
		if _, ok := got["u3"]; !ok {
			mt.Fatalf("expected u3 in shared guild set: %v", got)
		}
		if _, ok := got["u2"]; ok || len(got) != 2 {
			mt.Fatalf("unexpected shared guild set: %v", got)
		}
		evt := mt.GetStartedEvent()
		if evt == nil || evt.CommandName != "distinct" {
			mt.Fatalf("expected distinct command, got %v", evt)
		}
	})

	mt.Run("toggle_reaction_cas_retry_deleted_and_budget_exhaustion", func(mt *mtest.T) {
		gm := &GuildMongo{channelMsgColl: mt.DB.Collection(channelMessageCollectionName)}
		ctx := context.Background()
		ns := mt.DB.Name() + "." + channelMessageCollectionName

		// 1. Conflict on empty snapshot -> retry reads concurrent reaction -> succeeds.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, bson.D{
				{Key: "message_id", Value: "m1"},
				{Key: "guild_id", Value: "g1"},
				{Key: "channel_id", Value: "c1"},
				{Key: "deleted", Value: false},
				{Key: "reactions", Value: bson.A{}},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "value", Value: primitive.Null{}}),
			mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, bson.D{
				{Key: "message_id", Value: "m1"},
				{Key: "guild_id", Value: "g1"},
				{Key: "channel_id", Value: "c1"},
				{Key: "deleted", Value: false},
				{Key: "reactions", Value: bson.A{
					bson.D{{Key: "emoji", Value: "❤️"}, {Key: "user_ids", Value: bson.A{"u2"}}},
				}},
			}),
			mtest.CreateSuccessResponse(bson.E{
				Key: "value",
				Value: bson.D{
					{Key: "message_id", Value: "m1"},
					{Key: "reactions", Value: bson.A{
						bson.D{{Key: "emoji", Value: "❤️"}, {Key: "user_ids", Value: bson.A{"u2"}}},
						bson.D{{Key: "emoji", Value: "👍"}, {Key: "user_ids", Value: bson.A{"u1"}}},
					}},
				},
			}),
		)
		updated, err := gm.ToggleChannelMessageReaction(ctx, "g1", "c1", "m1", "👍", "u1", true)
		if err != nil || updated == nil || len(updated.Reactions) != 2 {
			mt.Fatalf("CAS retry ToggleChannelMessageReaction = (%+v, %v)", updated, err)
		}
		var famCmds []string
		for evt := mt.GetStartedEvent(); evt != nil; evt = mt.GetStartedEvent() {
			if evt.CommandName == "findAndModify" {
				famCmds = append(famCmds, evt.Command.String())
			}
		}
		if len(famCmds) != 2 || !strings.Contains(famCmds[0], "$or") || !strings.Contains(famCmds[0], "$exists") {
			mt.Fatalf("expected first CAS filter to use $or/$exists for empty reactions, got %v", famCmds)
		}
		if !strings.Contains(famCmds[1], "u2") {
			mt.Fatalf("expected second CAS filter to match concurrent reaction snapshot, got %s", famCmds[1])
		}

		// 2. Soft-deleted concurrently -> returns ErrRecordNotFound without exhausting budget.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, bson.D{
				{Key: "message_id", Value: "m2"},
				{Key: "deleted", Value: false},
				{Key: "reactions", Value: bson.A{}},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "value", Value: primitive.Null{}}),
			mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, bson.D{
				{Key: "message_id", Value: "m2"},
				{Key: "deleted", Value: true},
				{Key: "reactions", Value: bson.A{}},
			}),
		)
		if _, err := gm.ToggleChannelMessageReaction(ctx, "g1", "c1", "m2", "👍", "u1", true); !errs.ErrRecordNotFound.Is(err) {
			mt.Fatalf("expected ErrRecordNotFound for concurrently deleted message, got %v", err)
		}

		// 3. Exhaust all 8 CAS attempts on a live message -> ErrInternalServer.
		exhaustResps := make([]bson.D, 0, 17)
		for i := 0; i < 8; i++ {
			exhaustResps = append(exhaustResps,
				mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, bson.D{
					{Key: "message_id", Value: "m3"},
					{Key: "deleted", Value: false},
					{Key: "reactions", Value: bson.A{}},
				}),
				mtest.CreateSuccessResponse(bson.E{Key: "value", Value: primitive.Null{}}),
			)
		}
		exhaustResps = append(exhaustResps, mtest.CreateCursorResponse(0, ns, mtest.FirstBatch, bson.D{
			{Key: "message_id", Value: "m3"},
			{Key: "deleted", Value: false},
			{Key: "reactions", Value: bson.A{}},
		}))
		mt.AddMockResponses(exhaustResps...)
		_, err = gm.ToggleChannelMessageReaction(ctx, "g1", "c1", "m3", "👍", "u1", true)
		if !errs.ErrInternalServer.Is(err) || !strings.Contains(err.Error(), "reaction update conflict retry budget exhausted") {
			mt.Fatalf("expected ErrInternalServer retry budget exhausted, got %v", err)
		}
	})
}

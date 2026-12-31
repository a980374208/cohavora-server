// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	guildCollectionName            = "guild"
	guildRoleCollectionName        = "guild_role"
	guildChannelCollectionName     = "guild_channel"
	guildMemberCollectionName      = "guild_member"
	guildInviteCollectionName      = "guild_invite"
	guildBanCollectionName         = "guild_ban"
	guildMemberPrefCollectionName  = "guild_member_pref"
	guildChannelPrefCollectionName = "guild_channel_pref"
	channelMessageCollectionName   = "channel_message"
	channelSeqCollectionName       = "channel_seq"
	mediaBlobCollectionName        = "media_blob"
)

var _ repo.GuildDB = (*GuildMongo)(nil)

// GuildMongo implements repo.GuildDB over MongoDB collections.
type GuildMongo struct {
	tx             repo.TxRunner
	guildColl      *mongo.Collection
	roleColl       *mongo.Collection
	channelColl    *mongo.Collection
	memberColl     *mongo.Collection
	inviteColl     *mongo.Collection
	banColl        *mongo.Collection
	guildPrefColl  *mongo.Collection
	chanPrefColl   *mongo.Collection
	channelMsgColl *mongo.Collection
	seqColl        *mongo.Collection
	mediaBlobColl  *mongo.Collection
}

// GuildIndexes returns required indexes for `guild`.
func GuildIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "guild_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "invite_code", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "owner_user_id", Value: 1}}},
	}
}

// GuildRoleIndexes returns required indexes for `guild_role`.
func GuildRoleIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "role_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "position", Value: -1}}},
	}
}

// GuildChannelIndexes returns required indexes for `guild_channel`.
func GuildChannelIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "channel_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "position", Value: 1}}},
	}
}

// GuildMemberIndexes returns required indexes for `guild_member`.
func GuildMemberIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "user_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "joined_at_ms", Value: 1}}},
	}
}

// GuildInviteIndexes returns required indexes for `guild_invite`.
func GuildInviteIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "invite_code", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "guild_id", Value: 1}}},
	}
}

// GuildBanIndexes returns required indexes for `guild_ban`.
func GuildBanIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "user_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "created_at_ms", Value: -1}}},
	}
}

// GuildMemberPrefIndexes returns required indexes for `guild_member_pref`.
func GuildMemberPrefIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "user_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "user_id", Value: 1}}},
	}
}

// GuildChannelPrefIndexes returns required indexes for `guild_channel_pref`.
func GuildChannelPrefIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "channel_id", Value: 1}, {Key: "user_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "user_id", Value: 1}}},
	}
}

// ChannelMessageIndexes returns required indexes for `channel_message`.
func ChannelMessageIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "message_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "channel_id", Value: 1}, {Key: "seq", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "channel_id", Value: 1}, {Key: "pinned", Value: 1}, {Key: "seq", Value: -1}}},
		{Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "deleted", Value: 1}, {Key: "created_at_ms", Value: -1}}},
		{
			Keys: bson.D{{Key: "guild_id", Value: 1}, {Key: "channel_id", Value: 1}, {Key: "sender_user_id", Value: 1}, {Key: "client_msg_id", Value: 1}},
			Options: options.Index().
				SetUnique(true).
				SetPartialFilterExpression(bson.M{"client_msg_id": bson.M{"$type": "string", "$gt": ""}}),
		},
	}
}

// MediaBlobIndexes returns required indexes for `media_blob`.
func MediaBlobIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "media_id", Value: 1}}, Options: options.Index().SetUnique(true)},
	}
}

// NewGuildDB initializes GuildMongo and creates all required guild and channel message indexes.
func NewGuildDB(db *mongo.Database) (repo.GuildDB, error) {
	return NewGuildDBWithTx(db, nil)
}

// NewGuildDBWithTx initializes GuildMongo with an optional TxRunner and creates all required guild and channel message indexes.
func NewGuildDBWithTx(db *mongo.Database, tx repo.TxRunner) (repo.GuildDB, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	ctx := context.Background()
	g := &GuildMongo{
		tx:             tx,
		guildColl:      db.Collection(guildCollectionName),
		roleColl:       db.Collection(guildRoleCollectionName),
		channelColl:    db.Collection(guildChannelCollectionName),
		memberColl:     db.Collection(guildMemberCollectionName),
		inviteColl:     db.Collection(guildInviteCollectionName),
		banColl:        db.Collection(guildBanCollectionName),
		guildPrefColl:  db.Collection(guildMemberPrefCollectionName),
		chanPrefColl:   db.Collection(guildChannelPrefCollectionName),
		channelMsgColl: db.Collection(channelMessageCollectionName),
		seqColl:        db.Collection(channelSeqCollectionName),
		mediaBlobColl:  db.Collection(mediaBlobCollectionName),
	}
	for _, spec := range []struct {
		coll   *mongo.Collection
		models []mongo.IndexModel
	}{
		{g.guildColl, GuildIndexes()},
		{g.roleColl, GuildRoleIndexes()},
		{g.channelColl, GuildChannelIndexes()},
		{g.memberColl, GuildMemberIndexes()},
		{g.inviteColl, GuildInviteIndexes()},
		{g.banColl, GuildBanIndexes()},
		{g.guildPrefColl, GuildMemberPrefIndexes()},
		{g.chanPrefColl, GuildChannelPrefIndexes()},
		{g.channelMsgColl, ChannelMessageIndexes()},
		{g.mediaBlobColl, MediaBlobIndexes()},
	} {
		if err := ensureIndexes(ctx, spec.coll, spec.models); err != nil {
			return nil, err
		}
	}
	return g, nil
}

func (g *GuildMongo) runTx(ctx context.Context, fn func(context.Context) error) error {
	if g != nil && g.tx != nil {
		return g.tx.Transaction(ctx, fn)
	}
	return fn(ctx)
}

// CreateGuildBundle persists a newly initialized guild along with its seeded roles, channels, owner membership, and default invite.
func (g *GuildMongo) CreateGuildBundle(
	ctx context.Context,
	guild *model.Guild,
	roles []*model.GuildRole,
	channels []*model.GuildChannel,
	ownerMember *model.GuildMember,
	invite *model.GuildInvite,
) error {
	if guild == nil {
		return errs.ErrArgs.WrapMsg("guild is nil")
	}
	return g.runTx(ctx, func(txCtx context.Context) error {
		if _, err := g.guildColl.InsertOne(txCtx, guild); err != nil {
			return mapMongoErr(err, "")
		}
		if len(roles) > 0 {
			docs := make([]any, 0, len(roles))
			for _, r := range roles {
				docs = append(docs, r)
			}
			if _, err := g.roleColl.InsertMany(txCtx, docs); err != nil {
				return mapMongoErr(err, "")
			}
		}
		if len(channels) > 0 {
			docs := make([]any, 0, len(channels))
			for _, ch := range channels {
				docs = append(docs, ch)
			}
			if _, err := g.channelColl.InsertMany(txCtx, docs); err != nil {
				return mapMongoErr(err, "")
			}
		}
		if ownerMember != nil {
			if _, err := g.memberColl.InsertOne(txCtx, ownerMember); err != nil {
				return mapMongoErr(err, "")
			}
		}
		if invite != nil {
			if _, err := g.inviteColl.InsertOne(txCtx, invite); err != nil {
				return mapMongoErr(err, "")
			}
		}
		return nil
	})
}

// GetGuild fetches a guild by guild_id.
func (g *GuildMongo) GetGuild(ctx context.Context, guildID string) (*model.Guild, error) {
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return nil, errs.ErrGuildNotFound.WrapMsg("guild not found")
	}
	out, err := findOne[model.Guild](ctx, g.guildColl, bson.M{"guild_id": guildID})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errs.ErrGuildNotFound.WrapMsg("guild not found")
		}
		return nil, errs.Wrap(err)
	}
	return out, nil
}

// GetGuildsByIDs fetches guilds matching guildIDs.
func (g *GuildMongo) GetGuildsByIDs(ctx context.Context, guildIDs []string) ([]*model.Guild, error) {
	clean := deduplicateNonEmpty(guildIDs)
	if len(clean) == 0 {
		return []*model.Guild{}, nil
	}
	return findMany[*model.Guild](ctx, g.guildColl, bson.M{"guild_id": bson.M{"$in": clean}})
}

// GuildIDExists reports whether guildID is already used.
func (g *GuildMongo) GuildIDExists(ctx context.Context, guildID string) (bool, error) {
	cnt, err := g.guildColl.CountDocuments(ctx, bson.M{"guild_id": strings.TrimSpace(guildID)}, options.Count().SetLimit(1))
	if err != nil {
		return false, errs.Wrap(err)
	}
	return cnt > 0, nil
}

// UpdateGuild applies partial field updates to guildID and returns the updated guild.
func (g *GuildMongo) UpdateGuild(ctx context.Context, guildID string, fields map[string]any) (*model.Guild, error) {
	setDoc := make(bson.M, len(fields)+1)
	for k, v := range fields {
		setDoc[k] = v
	}
	if _, ok := setDoc["updated_at_ms"]; !ok {
		setDoc["updated_at_ms"] = time.Now().UnixMilli()
	}
	var updated model.Guild
	err := g.guildColl.FindOneAndUpdate(
		ctx,
		bson.M{"guild_id": strings.TrimSpace(guildID)},
		bson.M{"$set": setDoc},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errs.ErrGuildNotFound.WrapMsg("guild not found")
		}
		return nil, errs.Wrap(err)
	}
	return &updated, nil
}

// DeleteGuildCascade removes guildID and all associated roles, channels, memberships, invites, prefs, messages, and seq counters.
func (g *GuildMongo) DeleteGuildCascade(ctx context.Context, guildID string) error {
	guildID = strings.TrimSpace(guildID)
	return g.runTx(ctx, func(txCtx context.Context) error {
		res, err := g.guildColl.DeleteOne(txCtx, bson.M{"guild_id": guildID})
		if err != nil {
			return errs.Wrap(err)
		}
		if res.DeletedCount == 0 {
			return errs.ErrGuildNotFound.WrapMsg("guild not found")
		}
		filter := bson.M{"guild_id": guildID}
		for _, coll := range []*mongo.Collection{
			g.roleColl,
			g.channelColl,
			g.memberColl,
			g.inviteColl,
			g.banColl,
			g.guildPrefColl,
			g.chanPrefColl,
			g.channelMsgColl,
		} {
			if _, err := coll.DeleteMany(txCtx, filter); err != nil {
				return errs.Wrap(err)
			}
		}
		if _, err := g.seqColl.DeleteMany(txCtx, bson.M{
			"_id": primitive.Regex{Pattern: "^ch:" + regexp.QuoteMeta(guildID) + ":"},
		}); err != nil {
			return errs.Wrap(err)
		}
		return nil
	})
}

// CreateInvite persists a new guild invite code.
func (g *GuildMongo) CreateInvite(ctx context.Context, invite *model.GuildInvite) error {
	if invite == nil {
		return errs.ErrArgs.WrapMsg("invite is nil")
	}
	_, err := g.inviteColl.InsertOne(ctx, invite)
	return mapMongoErr(err, "")
}

// GetInviteByCode finds an invite record by invite_code (case-insensitive exact match).
func (g *GuildMongo) GetInviteByCode(ctx context.Context, code string) (*model.GuildInvite, error) {
	code = strings.TrimSpace(code)
	if code == "" {
		return nil, errs.ErrGuildInviteInvalid.WrapMsg("invite code is empty")
	}
	inv, err := findOne[model.GuildInvite](ctx, g.inviteColl, bson.M{
		"invite_code": primitive.Regex{Pattern: "^" + regexp.QuoteMeta(code) + "$", Options: "i"},
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errs.ErrGuildInviteInvalid.WrapMsg("invite code not found")
		}
		return nil, errs.Wrap(err)
	}
	return inv, nil
}

// GetGuildByDefaultInviteCode resolves a guild by its primary invite_code field.
func (g *GuildMongo) GetGuildByDefaultInviteCode(ctx context.Context, code string) (*model.Guild, error) {
	code = strings.TrimSpace(code)
	if code == "" {
		return nil, errs.ErrGuildInviteInvalid.WrapMsg("invite code is empty")
	}
	out, err := findOne[model.Guild](ctx, g.guildColl, bson.M{
		"invite_code": primitive.Regex{Pattern: "^" + regexp.QuoteMeta(code) + "$", Options: "i"},
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errs.ErrGuildInviteInvalid.WrapMsg("invite code not found")
		}
		return nil, errs.Wrap(err)
	}
	return out, nil
}

// ListRoles returns all roles of guildID ordered by position descending.
func (g *GuildMongo) ListRoles(ctx context.Context, guildID string) ([]*model.GuildRole, error) {
	opts := options.Find().SetSort(bson.D{{Key: "position", Value: -1}, {Key: "role_id", Value: 1}})
	return findMany[*model.GuildRole](ctx, g.roleColl, bson.M{"guild_id": strings.TrimSpace(guildID)}, opts)
}

// UpsertRole creates or replaces a guild role document.
func (g *GuildMongo) UpsertRole(ctx context.Context, role *model.GuildRole) error {
	if role == nil || strings.TrimSpace(role.GuildID) == "" || strings.TrimSpace(role.RoleID) == "" {
		return errs.ErrArgs.WrapMsg("guild role is invalid")
	}
	cp := *role
	cp.GuildID = strings.TrimSpace(cp.GuildID)
	cp.RoleID = strings.TrimSpace(cp.RoleID)
	_, err := g.roleColl.ReplaceOne(
		ctx,
		bson.M{"guild_id": cp.GuildID, "role_id": cp.RoleID},
		&cp,
		options.Replace().SetUpsert(true),
	)
	return mapMongoErr(err, "")
}

// DeleteRoleAndDetach deletes a role document, strips roleID from guild members, and removes channel overwrites targeting roleID.
func (g *GuildMongo) DeleteRoleAndDetach(ctx context.Context, guildID, roleID string) error {
	guildID = strings.TrimSpace(guildID)
	roleID = strings.TrimSpace(roleID)
	return g.runTx(ctx, func(txCtx context.Context) error {
		res, err := g.roleColl.DeleteOne(txCtx, bson.M{"guild_id": guildID, "role_id": roleID})
		if err != nil {
			return errs.Wrap(err)
		}
		if res.DeletedCount == 0 {
			return errs.ErrRecordNotFound.WrapMsg("guild role not found")
		}
		nowMs := time.Now().UnixMilli()
		if _, err := g.memberColl.UpdateMany(
			txCtx,
			bson.M{"guild_id": guildID, "role_ids": roleID},
			bson.M{
				"$pull": bson.M{"role_ids": roleID},
				"$set":  bson.M{"updated_at_ms": nowMs},
			},
		); err != nil {
			return errs.Wrap(err)
		}
		if _, err := g.channelColl.UpdateMany(
			txCtx,
			bson.M{"guild_id": guildID, "overwrites.target_id": roleID},
			bson.M{
				"$pull": bson.M{
					"overwrites": bson.M{
						"target_type": model.ChannelOverwriteTargetRole,
						"target_id":   roleID,
					},
				},
				"$set": bson.M{"updated_at_ms": nowMs},
			},
		); err != nil {
			return errs.Wrap(err)
		}
		return nil
	})
}

// GetBan loads a guild ban entry for (guildID, userID), returning (nil, nil) if not banned.
func (g *GuildMongo) GetBan(ctx context.Context, guildID, userID string) (*model.GuildBan, error) {
	b, err := findOne[model.GuildBan](ctx, g.banColl, bson.M{
		"guild_id": strings.TrimSpace(guildID),
		"user_id":  strings.TrimSpace(userID),
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, errs.Wrap(err)
	}
	return b, nil
}

// ListBans lists all ban records of guildID ordered newest-first.
func (g *GuildMongo) ListBans(ctx context.Context, guildID string) ([]*model.GuildBan, error) {
	opts := options.Find().SetSort(bson.D{{Key: "created_at_ms", Value: -1}, {Key: "user_id", Value: 1}})
	return findMany[*model.GuildBan](ctx, g.banColl, bson.M{"guild_id": strings.TrimSpace(guildID)}, opts)
}

// UpsertBan inserts or replaces a ban record for (guildID, userID).
func (g *GuildMongo) UpsertBan(ctx context.Context, ban *model.GuildBan) error {
	if ban == nil || strings.TrimSpace(ban.GuildID) == "" || strings.TrimSpace(ban.UserID) == "" {
		return errs.ErrArgs.WrapMsg("guild ban is invalid")
	}
	cp := *ban
	cp.GuildID = strings.TrimSpace(cp.GuildID)
	cp.UserID = strings.TrimSpace(cp.UserID)
	cp.OperatorUserID = strings.TrimSpace(cp.OperatorUserID)
	if cp.CreatedAtMs <= 0 {
		cp.CreatedAtMs = time.Now().UnixMilli()
	}
	_, err := g.banColl.ReplaceOne(
		ctx,
		bson.M{"guild_id": cp.GuildID, "user_id": cp.UserID},
		&cp,
		options.Replace().SetUpsert(true),
	)
	return errs.Wrap(err)
}

// DeleteBan removes a ban record for (guildID, userID) and reports whether a record existed.
func (g *GuildMongo) DeleteBan(ctx context.Context, guildID, userID string) (bool, error) {
	res, err := g.banColl.DeleteOne(ctx, bson.M{
		"guild_id": strings.TrimSpace(guildID),
		"user_id":  strings.TrimSpace(userID),
	})
	if err != nil {
		return false, errs.Wrap(err)
	}
	return res.DeletedCount > 0, nil
}

// GetMember loads a member record for (guildID, userID), returning (nil, nil) if not a member.
func (g *GuildMongo) GetMember(ctx context.Context, guildID, userID string) (*model.GuildMember, error) {
	m, err := findOne[model.GuildMember](ctx, g.memberColl, bson.M{
		"guild_id": strings.TrimSpace(guildID),
		"user_id":  strings.TrimSpace(userID),
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, errs.Wrap(err)
	}
	return m, nil
}

// ListGuildMembers lists all members of guildID ordered by joined_at_ms ascending.
func (g *GuildMongo) ListGuildMembers(ctx context.Context, guildID string) ([]*model.GuildMember, error) {
	opts := options.Find().SetSort(bson.D{{Key: "joined_at_ms", Value: 1}, {Key: "user_id", Value: 1}})
	return findMany[*model.GuildMember](ctx, g.memberColl, bson.M{"guild_id": strings.TrimSpace(guildID)}, opts)
}

// ListUserGuildMemberships lists all guild memberships of userID ordered by joined_at_ms ascending.
func (g *GuildMongo) ListUserGuildMemberships(ctx context.Context, userID string) ([]*model.GuildMember, error) {
	opts := options.Find().SetSort(bson.D{{Key: "joined_at_ms", Value: 1}, {Key: "guild_id", Value: 1}})
	return findMany[*model.GuildMember](ctx, g.memberColl, bson.M{"user_id": strings.TrimSpace(userID)}, opts)
}

// FilterSharedGuildUserIDs returns the subset of candidateUserIDs belonging to at least one guild in guildIDs.
func (g *GuildMongo) FilterSharedGuildUserIDs(ctx context.Context, guildIDs []string, candidateUserIDs []string) (map[string]struct{}, error) {
	cleanGuilds := deduplicateNonEmpty(guildIDs)
	cleanUsers := deduplicateNonEmpty(candidateUserIDs)
	if len(cleanGuilds) == 0 || len(cleanUsers) == 0 {
		return map[string]struct{}{}, nil
	}
	values, err := g.memberColl.Distinct(ctx, "user_id", bson.M{
		"guild_id": bson.M{"$in": cleanGuilds},
		"user_id":  bson.M{"$in": cleanUsers},
	})
	if err != nil {
		return nil, errs.Wrap(err)
	}
	out := make(map[string]struct{}, len(values))
	for _, val := range values {
		if uid, ok := val.(string); ok {
			if uid = strings.TrimSpace(uid); uid != "" {
				out[uid] = struct{}{}
			}
		}
	}
	return out, nil
}

// AddMember idempotently inserts a guild membership record.
func (g *GuildMongo) AddMember(ctx context.Context, member *model.GuildMember) error {
	if member == nil {
		return errs.ErrArgs.WrapMsg("member is nil")
	}
	_, err := g.memberColl.UpdateOne(
		ctx,
		bson.M{"guild_id": member.GuildID, "user_id": member.UserID},
		bson.M{"$setOnInsert": member},
		options.Update().SetUpsert(true),
	)
	return errs.Wrap(err)
}

// UpdateMemberRoles replaces the assigned roleIDs of an existing guild member.
func (g *GuildMongo) UpdateMemberRoles(ctx context.Context, guildID, userID string, roleIDs []string, updatedAtMs int64) error {
	if roleIDs == nil {
		roleIDs = []string{}
	}
	res, err := g.memberColl.UpdateOne(
		ctx,
		bson.M{"guild_id": strings.TrimSpace(guildID), "user_id": strings.TrimSpace(userID)},
		bson.M{"$set": bson.M{"role_ids": roleIDs, "updated_at_ms": updatedAtMs}},
	)
	if err != nil {
		return errs.Wrap(err)
	}
	if res.MatchedCount == 0 {
		return errs.ErrRecordNotFound.WrapMsg("guild member not found")
	}
	return nil
}

// RemoveMember removes userID from guildID and cleans up their guild/channel prefs.
func (g *GuildMongo) RemoveMember(ctx context.Context, guildID, userID string) error {
	guildID = strings.TrimSpace(guildID)
	userID = strings.TrimSpace(userID)
	if _, err := g.memberColl.DeleteOne(ctx, bson.M{"guild_id": guildID, "user_id": userID}); err != nil {
		return errs.Wrap(err)
	}
	_, _ = g.guildPrefColl.DeleteOne(ctx, bson.M{"guild_id": guildID, "user_id": userID})
	_, _ = g.chanPrefColl.DeleteMany(ctx, bson.M{"guild_id": guildID, "user_id": userID})
	return nil
}

// GetChannel fetches a channel by (guildID, channelID).
func (g *GuildMongo) GetChannel(ctx context.Context, guildID, channelID string) (*model.GuildChannel, error) {
	ch, err := findOne[model.GuildChannel](ctx, g.channelColl, bson.M{
		"guild_id":   strings.TrimSpace(guildID),
		"channel_id": strings.TrimSpace(channelID),
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errs.ErrChannelNotFound.WrapMsg("channel not found")
		}
		return nil, errs.Wrap(err)
	}
	return ch, nil
}

// ListChannels lists all channels of guildID ordered by position ascending.
func (g *GuildMongo) ListChannels(ctx context.Context, guildID string) ([]*model.GuildChannel, error) {
	opts := options.Find().SetSort(bson.D{{Key: "position", Value: 1}, {Key: "created_at_ms", Value: 1}, {Key: "channel_id", Value: 1}})
	return findMany[*model.GuildChannel](ctx, g.channelColl, bson.M{"guild_id": strings.TrimSpace(guildID)}, opts)
}

// CreateChannel inserts a new guild channel.
func (g *GuildMongo) CreateChannel(ctx context.Context, ch *model.GuildChannel) error {
	if ch == nil {
		return errs.ErrArgs.WrapMsg("channel is nil")
	}
	_, err := g.channelColl.InsertOne(ctx, ch)
	return mapMongoErr(err, "")
}

// UpdateChannel applies partial field updates to (guildID, channelID) and returns the updated channel.
func (g *GuildMongo) UpdateChannel(ctx context.Context, guildID, channelID string, fields map[string]any) (*model.GuildChannel, error) {
	setDoc := make(bson.M, len(fields)+1)
	for k, v := range fields {
		setDoc[k] = v
	}
	if _, ok := setDoc["updated_at_ms"]; !ok {
		setDoc["updated_at_ms"] = time.Now().UnixMilli()
	}
	var updated model.GuildChannel
	err := g.channelColl.FindOneAndUpdate(
		ctx,
		bson.M{"guild_id": strings.TrimSpace(guildID), "channel_id": strings.TrimSpace(channelID)},
		bson.M{"$set": setDoc},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, errs.ErrChannelNotFound.WrapMsg("channel not found")
		}
		return nil, errs.Wrap(err)
	}
	return &updated, nil
}

// UpdateChannelLastPreviewIfSeq updates last_msg_preview only when last_msg_seq still equals expectedSeq.
func (g *GuildMongo) UpdateChannelLastPreviewIfSeq(ctx context.Context, guildID, channelID string, expectedSeq int64, preview string) error {
	_, err := g.channelColl.UpdateOne(
		ctx,
		bson.M{
			"guild_id":     strings.TrimSpace(guildID),
			"channel_id":   strings.TrimSpace(channelID),
			"last_msg_seq": expectedSeq,
		},
		bson.M{
			"$set": bson.M{
				"last_msg_preview": preview,
				"updated_at_ms":    time.Now().UnixMilli(),
			},
		},
	)
	return errs.Wrap(err)
}

// DeleteChannel removes (guildID, channelID) and associated channel prefs, messages, seq counter, and channel invites.
func (g *GuildMongo) DeleteChannel(ctx context.Context, guildID, channelID string) error {
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	return g.runTx(ctx, func(txCtx context.Context) error {
		filter := bson.M{"guild_id": guildID, "channel_id": channelID}
		res, err := g.channelColl.DeleteOne(txCtx, filter)
		if err != nil {
			return errs.Wrap(err)
		}
		if res.DeletedCount == 0 {
			return errs.ErrChannelNotFound.WrapMsg("channel not found")
		}
		if _, err := g.chanPrefColl.DeleteMany(txCtx, filter); err != nil {
			return errs.Wrap(err)
		}
		if _, err := g.channelMsgColl.DeleteMany(txCtx, filter); err != nil {
			return errs.Wrap(err)
		}
		if _, err := g.seqColl.DeleteOne(txCtx, bson.M{"_id": "ch:" + guildID + ":" + channelID}); err != nil {
			return errs.Wrap(err)
		}
		if _, err := g.inviteColl.DeleteMany(txCtx, filter); err != nil {
			return errs.Wrap(err)
		}
		return nil
	})
}

// ClearParentChannel detaches child channels when their parent category is deleted.
func (g *GuildMongo) ClearParentChannel(ctx context.Context, guildID, parentChannelID string) error {
	_, err := g.channelColl.UpdateMany(
		ctx,
		bson.M{"guild_id": strings.TrimSpace(guildID), "parent_id": strings.TrimSpace(parentChannelID)},
		bson.M{"$set": bson.M{"parent_id": "", "updated_at_ms": time.Now().UnixMilli()}},
	)
	return errs.Wrap(err)
}

// GetGuildPref fetches per-user guild settings, returning (nil, nil) when uninitialized.
func (g *GuildMongo) GetGuildPref(ctx context.Context, guildID, userID string) (*model.GuildMemberPref, error) {
	p, err := findOne[model.GuildMemberPref](ctx, g.guildPrefColl, bson.M{
		"guild_id": strings.TrimSpace(guildID),
		"user_id":  strings.TrimSpace(userID),
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, errs.Wrap(err)
	}
	return p, nil
}

// ListGuildPrefsByGuild fetches all member guild prefs for guildID, indexed by user_id.
func (g *GuildMongo) ListGuildPrefsByGuild(ctx context.Context, guildID string) (map[string]*model.GuildMemberPref, error) {
	rows, err := findMany[*model.GuildMemberPref](ctx, g.guildPrefColl, bson.M{
		"guild_id": strings.TrimSpace(guildID),
	})
	if err != nil {
		return nil, err
	}
	out := make(map[string]*model.GuildMemberPref, len(rows))
	for _, r := range rows {
		if r != nil {
			out[r.UserID] = r
		}
	}
	return out, nil
}

// ListUserGuildPrefs fetches a user's guild settings across guildIDs, indexed by guild_id.
func (g *GuildMongo) ListUserGuildPrefs(ctx context.Context, userID string, guildIDs []string) (map[string]*model.GuildMemberPref, error) {
	out := make(map[string]*model.GuildMemberPref, len(guildIDs))
	clean := deduplicateNonEmpty(guildIDs)
	if len(clean) == 0 {
		return out, nil
	}
	rows, err := findMany[*model.GuildMemberPref](ctx, g.guildPrefColl, bson.M{
		"user_id":  strings.TrimSpace(userID),
		"guild_id": bson.M{"$in": clean},
	})
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		if r != nil {
			out[r.GuildID] = r
		}
	}
	return out, nil
}

// UpsertGuildPref creates or updates per-user guild settings.
func (g *GuildMongo) UpsertGuildPref(ctx context.Context, pref *model.GuildMemberPref) error {
	if pref == nil {
		return errs.ErrArgs.WrapMsg("guild pref is nil")
	}
	if pref.UpdatedAtMs <= 0 {
		pref.UpdatedAtMs = time.Now().UnixMilli()
	}
	_, err := g.guildPrefColl.UpdateOne(
		ctx,
		bson.M{"guild_id": pref.GuildID, "user_id": pref.UserID},
		bson.M{"$set": pref},
		options.Update().SetUpsert(true),
	)
	return errs.Wrap(err)
}

// GetChannelPref fetches per-user channel settings, returning (nil, nil) when uninitialized.
func (g *GuildMongo) GetChannelPref(ctx context.Context, guildID, channelID, userID string) (*model.GuildChannelPref, error) {
	p, err := findOne[model.GuildChannelPref](ctx, g.chanPrefColl, bson.M{
		"guild_id":   strings.TrimSpace(guildID),
		"channel_id": strings.TrimSpace(channelID),
		"user_id":    strings.TrimSpace(userID),
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, errs.Wrap(err)
	}
	return p, nil
}

// ListUserChannelPrefs fetches all channel prefs for (guildID, userID), indexed by channel_id.
func (g *GuildMongo) ListUserChannelPrefs(ctx context.Context, guildID, userID string) (map[string]*model.GuildChannelPref, error) {
	rows, err := findMany[*model.GuildChannelPref](ctx, g.chanPrefColl, bson.M{
		"guild_id": strings.TrimSpace(guildID),
		"user_id":  strings.TrimSpace(userID),
	})
	if err != nil {
		return nil, err
	}
	out := make(map[string]*model.GuildChannelPref, len(rows))
	for _, r := range rows {
		if r != nil {
			out[r.ChannelID] = r
		}
	}
	return out, nil
}

// UpsertChannelPref creates or updates per-user channel settings.
func (g *GuildMongo) UpsertChannelPref(ctx context.Context, pref *model.GuildChannelPref) error {
	if pref == nil {
		return errs.ErrArgs.WrapMsg("channel pref is nil")
	}
	if pref.UpdatedAtMs <= 0 {
		pref.UpdatedAtMs = time.Now().UnixMilli()
	}
	_, err := g.chanPrefColl.UpdateOne(
		ctx,
		bson.M{"guild_id": pref.GuildID, "channel_id": pref.ChannelID, "user_id": pref.UserID},
		bson.M{"$set": pref},
		options.Update().SetUpsert(true),
	)
	return errs.Wrap(err)
}

// NextChannelMsgSeq atomically allocates the next monotonic sequence number for (guildID, channelID).
func (g *GuildMongo) NextChannelMsgSeq(ctx context.Context, guildID, channelID string) (int64, error) {
	var doc struct {
		Seq int64 `bson:"seq"`
	}
	key := "ch:" + strings.TrimSpace(guildID) + ":" + strings.TrimSpace(channelID)
	err := g.seqColl.FindOneAndUpdate(
		ctx,
		bson.M{"_id": key},
		bson.M{"$inc": bson.M{"seq": int64(1)}},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&doc)
	if err != nil {
		return 0, errs.Wrap(err)
	}
	return doc.Seq, nil
}

// FindChannelMessageByClientID resolves a previously persisted message for client retry idempotency.
func (g *GuildMongo) FindChannelMessageByClientID(ctx context.Context, guildID, channelID, senderUserID, clientMsgID string) (*model.ChannelMessage, error) {
	clientMsgID = strings.TrimSpace(clientMsgID)
	if clientMsgID == "" {
		return nil, nil
	}
	msg, err := findOne[model.ChannelMessage](ctx, g.channelMsgColl, bson.M{
		"guild_id":       strings.TrimSpace(guildID),
		"channel_id":     strings.TrimSpace(channelID),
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

// CreateChannelMessageAndTouchChannel inserts msg and advances the parent channel's lastMsgSeq/Preview/AtMs.
func (g *GuildMongo) CreateChannelMessageAndTouchChannel(ctx context.Context, msg *model.ChannelMessage, preview string) error {
	if msg == nil {
		return errs.ErrArgs.WrapMsg("channel message is nil")
	}
	if msg.Mentions == nil {
		msg.Mentions = []string{}
	}
	if msg.Reactions == nil {
		msg.Reactions = []model.MessageReaction{}
	}
	return g.runTx(ctx, func(txCtx context.Context) error {
		if _, err := g.channelMsgColl.InsertOne(txCtx, msg); err != nil {
			return mapMongoErr(err, "")
		}
		_, err := g.channelColl.UpdateOne(
			txCtx,
			bson.M{"guild_id": msg.GuildID, "channel_id": msg.ChannelID},
			bson.M{
				"$max": bson.M{
					"last_msg_seq":   msg.Seq,
					"last_msg_at_ms": msg.CreatedAtMs,
				},
				"$set": bson.M{
					"last_msg_preview": preview,
					"updated_at_ms":    msg.CreatedAtMs,
				},
			},
		)
		return errs.Wrap(err)
	})
}

// GetChannelMessage loads a message by (guildID, channelID, messageID).
func (g *GuildMongo) GetChannelMessage(ctx context.Context, guildID, channelID, messageID string) (*model.ChannelMessage, error) {
	msg, err := findOne[model.ChannelMessage](ctx, g.channelMsgColl, bson.M{
		"guild_id":   strings.TrimSpace(guildID),
		"channel_id": strings.TrimSpace(channelID),
		"message_id": strings.TrimSpace(messageID),
	})
	if err != nil {
		return nil, mapMongoErr(err, "channel message not found")
	}
	return msg, nil
}

// ListChannelMessages loads up to limit non-deleted messages before beforeSeq (when > 0), ordered ascending by seq.
func (g *GuildMongo) ListChannelMessages(
	ctx context.Context,
	guildID, channelID string,
	beforeSeq int64,
	limit int64,
	pinnedOnly bool,
) ([]*model.ChannelMessage, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	filter := bson.M{
		"guild_id":   strings.TrimSpace(guildID),
		"channel_id": strings.TrimSpace(channelID),
		"deleted":    false,
	}
	if pinnedOnly {
		filter["pinned"] = true
	}
	if beforeSeq > 0 {
		filter["seq"] = bson.M{"$lt": beforeSeq}
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "seq", Value: -1}}).
		SetLimit(limit + 1)
	rows, err := findMany[*model.ChannelMessage](ctx, g.channelMsgColl, filter, opts)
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

// ToggleChannelMessageReaction adds or removes userID's emoji reaction on (guildID, channelID, messageID) using optimistic CAS retries.
func (g *GuildMongo) ToggleChannelMessageReaction(
	ctx context.Context,
	guildID, channelID, messageID, emoji, userID string,
	add bool,
) (*model.ChannelMessage, error) {
	const maxReactionCASAttempts = 8
	guildID = strings.TrimSpace(guildID)
	channelID = strings.TrimSpace(channelID)
	messageID = strings.TrimSpace(messageID)

	for attempt := 0; attempt < maxReactionCASAttempts; attempt++ {
		msg, err := g.GetChannelMessage(ctx, guildID, channelID, messageID)
		if err != nil {
			return nil, err
		}
		if msg.Deleted {
			return nil, errs.ErrRecordNotFound.WrapMsg("channel message is deleted")
		}
		next := ApplyMessageReaction(msg.Reactions, emoji, userID, add)
		filter := bson.M{
			"guild_id":   guildID,
			"channel_id": channelID,
			"message_id": messageID,
			"deleted":    false,
		}
		if len(msg.Reactions) == 0 {
			filter["$or"] = []bson.M{
				{"reactions": []model.MessageReaction{}},
				{"reactions": bson.M{"$exists": false}},
				{"reactions": nil},
			}
		} else {
			filter["reactions"] = msg.Reactions
		}
		var updated model.ChannelMessage
		err = g.channelMsgColl.FindOneAndUpdate(
			ctx,
			filter,
			bson.M{"$set": bson.M{"reactions": next}},
			options.FindOneAndUpdate().SetReturnDocument(options.After),
		).Decode(&updated)
		if err == nil {
			return &updated, nil
		}
		if errors.Is(err, mongo.ErrNoDocuments) {
			if attempt == maxReactionCASAttempts-1 {
				latest, checkErr := g.GetChannelMessage(ctx, guildID, channelID, messageID)
				if checkErr != nil {
					return nil, checkErr
				}
				if latest.Deleted {
					return nil, errs.ErrRecordNotFound.WrapMsg("channel message is deleted")
				}
				return nil, errs.ErrInternalServer.WrapMsg("reaction update conflict retry budget exhausted")
			}
			continue
		}
		return nil, mapMongoErr(err, "channel message not found")
	}
	return nil, errs.ErrInternalServer.WrapMsg("reaction update conflict retry budget exhausted")
}

// ApplyMessageReaction deterministically adds or removes userID on emoji within reactions.
func ApplyMessageReaction(existing []model.MessageReaction, emoji, userID string, add bool) []model.MessageReaction {
	emoji = strings.TrimSpace(emoji)
	userID = strings.TrimSpace(userID)
	out := make([]model.MessageReaction, 0, len(existing)+1)
	foundEmoji := false
	for _, item := range existing {
		users := make([]string, 0, len(item.UserIDs)+1)
		hasUser := false
		for _, uid := range item.UserIDs {
			if uid == userID {
				hasUser = true
				if item.Emoji == emoji && !add {
					continue
				}
			}
			users = append(users, uid)
		}
		if item.Emoji == emoji {
			foundEmoji = true
			if add && !hasUser {
				users = append(users, userID)
			}
		}
		if len(users) > 0 {
			out = append(out, model.MessageReaction{
				Emoji:   item.Emoji,
				UserIDs: users,
			})
		}
	}
	if add && !foundEmoji && emoji != "" && userID != "" {
		out = append(out, model.MessageReaction{
			Emoji:   emoji,
			UserIDs: []string{userID},
		})
	}
	return out
}

// SetChannelMessagePinned updates the pinned state on (guildID, channelID, messageID).
func (g *GuildMongo) SetChannelMessagePinned(
	ctx context.Context,
	guildID, channelID, messageID string,
	pinned bool,
) (*model.ChannelMessage, error) {
	var updated model.ChannelMessage
	err := g.channelMsgColl.FindOneAndUpdate(
		ctx,
		bson.M{
			"guild_id":   strings.TrimSpace(guildID),
			"channel_id": strings.TrimSpace(channelID),
			"message_id": strings.TrimSpace(messageID),
			"deleted":    false,
		},
		bson.M{"$set": bson.M{"pinned": pinned}},
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&updated)
	if err != nil {
		return nil, mapMongoErr(err, "channel message not found")
	}
	return &updated, nil
}

// SoftDeleteChannelMessage marks a channel message deleted and unpins it.
func (g *GuildMongo) SoftDeleteChannelMessage(ctx context.Context, guildID, channelID, messageID string) error {
	res, err := g.channelMsgColl.UpdateOne(
		ctx,
		bson.M{
			"guild_id":   strings.TrimSpace(guildID),
			"channel_id": strings.TrimSpace(channelID),
			"message_id": strings.TrimSpace(messageID),
		},
		bson.M{"$set": bson.M{"deleted": true, "pinned": false}},
	)
	if err != nil {
		return errs.Wrap(err)
	}
	if res.MatchedCount == 0 {
		return errs.ErrRecordNotFound.WrapMsg("channel message not found")
	}
	return nil
}

// SearchChannelMessages searches non-deleted messages in guildID restricted strictly to allowedChannelIDs by keyword.
func (g *GuildMongo) SearchChannelMessages(
	ctx context.Context,
	guildID string,
	allowedChannelIDs []string,
	keyword string,
	limit int64,
) ([]*model.ChannelMessage, error) {
	cleanAllowedIDs := deduplicateNonEmpty(allowedChannelIDs)
	if len(cleanAllowedIDs) == 0 {
		return []*model.ChannelMessage{}, nil
	}
	kw := trimRunes(keyword, maxKeywordRunes)
	if kw == "" {
		return []*model.ChannelMessage{}, nil
	}
	if limit <= 0 {
		limit = 30
	}
	if limit > 100 {
		limit = 100
	}
	filter := bson.M{
		"guild_id":   strings.TrimSpace(guildID),
		"channel_id": bson.M{"$in": cleanAllowedIDs},
		"deleted":    false,
		"content":    primitive.Regex{Pattern: regexp.QuoteMeta(kw), Options: "i"},
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "created_at_ms", Value: -1}, {Key: "seq", Value: -1}}).
		SetLimit(limit)
	return findMany[*model.ChannelMessage](ctx, g.channelMsgColl, filter, opts)
}

// SaveMediaBlob inserts a binary media blob document into `media_blob`.
func (g *GuildMongo) SaveMediaBlob(ctx context.Context, blob *model.MediaBlob) error {
	if blob == nil || strings.TrimSpace(blob.MediaID) == "" {
		return errs.ErrArgs.WrapMsg("media blob is invalid")
	}
	_, err := g.mediaBlobColl.InsertOne(ctx, blob)
	return mapMongoErr(err, "")
}

// GetMediaBlob loads a binary media blob document from `media_blob` by media_id.
func (g *GuildMongo) GetMediaBlob(ctx context.Context, mediaID string) (*model.MediaBlob, error) {
	id := strings.TrimSpace(mediaID)
	if id == "" {
		return nil, errs.ErrRecordNotFound.WrapMsg("media blob not found")
	}
	blob, err := findOne[model.MediaBlob](ctx, g.mediaBlobColl, bson.M{"media_id": id})
	if err != nil {
		return nil, mapMongoErr(err, "media blob not found")
	}
	return blob, nil
}

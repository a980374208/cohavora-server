// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
)

const (
	txModeUnknown int32 = iota
	txModeSupported
	txModeUnsupported
)

type txRunner struct {
	client *mongo.Client
	mode   atomic.Int32
}

// NewTxRunner creates a repo.TxRunner backed by c.
// On replica sets and mongos it executes fn inside a MongoDB multi-document transaction;
// on standalone deployments that do not support transactions it falls back cleanly.
func NewTxRunner(c *Client) repo.TxRunner {
	var raw *mongo.Client
	if c != nil {
		raw = c.Raw()
	}
	return &txRunner{client: raw}
}

func (r *txRunner) Transaction(ctx context.Context, fn func(ctx context.Context) error) error {
	if fn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || r.client == nil {
		return fn(ctx)
	}
	if mongo.SessionFromContext(ctx) != nil {
		return fn(ctx)
	}

	if r.mode.Load() == txModeUnsupported {
		return fn(ctx)
	}
	if r.mode.Load() == txModeUnknown {
		if supported, ok := probeTransactionsSupported(ctx, r.client); ok {
			if !supported {
				r.mode.Store(txModeUnsupported)
				return fn(ctx)
			}
			r.mode.Store(txModeSupported)
		}
	}

	sess, err := r.client.StartSession()
	if err != nil {
		if isTransactionUnsupportedErr(err) {
			r.mode.Store(txModeUnsupported)
			return fn(ctx)
		}
		return errs.Wrap(err)
	}
	defer sess.EndSession(ctx)

	_, err = sess.WithTransaction(ctx, func(sessCtx mongo.SessionContext) (any, error) {
		return nil, fn(sessCtx)
	})
	if err != nil {
		if isTransactionUnsupportedErr(err) {
			r.mode.Store(txModeUnsupported)
			return fn(ctx)
		}
		return err
	}
	return nil
}

func probeTransactionsSupported(ctx context.Context, client *mongo.Client) (supported bool, known bool) {
	if client == nil {
		return false, false
	}
	var res struct {
		SetName string `bson:"setName"`
		Msg     string `bson:"msg"`
	}
	if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&res); err != nil {
		return false, false
	}
	if strings.TrimSpace(res.SetName) != "" || res.Msg == "isdbgrid" {
		return true, true
	}
	return false, true
}

func isTransactionUnsupportedErr(err error) bool {
	if err == nil {
		return false
	}
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) && cmdErr.Code == 20 {
		lower := strings.ToLower(cmdErr.Message)
		if strings.Contains(lower, "replica set") || strings.Contains(lower, "mongos") || strings.Contains(lower, "transaction") {
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "transaction numbers are only allowed on a replica set member or mongos") ||
		strings.Contains(lower, "sessions are not supported") ||
		strings.Contains(lower, "transactions are not supported") ||
		(strings.Contains(lower, "standalone") && strings.Contains(lower, "transaction"))
}

func mapMongoErr(err error, notFoundMsg string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		if notFoundMsg != "" {
			return errs.ErrRecordNotFound.WrapMsg(notFoundMsg)
		}
		return errs.ErrRecordNotFound.Wrap()
	}
	if mongo.IsDuplicateKeyError(err) {
		return errs.ErrDuplicateKey.WrapMsg(err.Error())
	}
	return errs.Wrap(err)
}

func ensureIndexes(ctx context.Context, coll *mongo.Collection, models []mongo.IndexModel) error {
	if coll == nil || len(models) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := coll.Indexes().CreateMany(ctx, models); err != nil {
		return errs.Wrap(err)
	}
	return nil
}

func findOne[T any](ctx context.Context, coll *mongo.Collection, filter any, opts ...*options.FindOneOptions) (*T, error) {
	var out T
	if err := coll.FindOne(ctx, filter, opts...).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

func findMany[T any](ctx context.Context, coll *mongo.Collection, filter any, opts ...*options.FindOptions) ([]T, error) {
	cursor, err := coll.Find(ctx, filter, opts...)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	defer cursor.Close(ctx)

	out := make([]T, 0)
	if err := cursor.All(ctx, &out); err != nil {
		return nil, errs.Wrap(err)
	}
	return out, nil
}

func deduplicateNonEmpty(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		val := strings.TrimSpace(raw)
		if val == "" {
			continue
		}
		if _, exists := seen[val]; exists {
			continue
		}
		seen[val] = struct{}{}
		out = append(out, val)
	}
	return out
}

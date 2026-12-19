// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"

	"github.com/a980374208/cohavora-server/internal/config"
)

// Client wraps a MongoDB client and its bound application database.
type Client struct {
	client   *mongo.Client
	database *mongo.Database
	maxRetry int
}

// BuildClientOptions validates cfg and constructs MongoDB driver client options without opening network connections.
func BuildClientOptions(cfg config.MongoConfig) (*options.ClientOptions, error) {
	dbName := strings.TrimSpace(cfg.Database)
	if dbName == "" {
		return nil, errors.New("mongo: database is required")
	}
	if cfg.MaxPoolSize < 0 {
		return nil, fmt.Errorf("mongo: maxPoolSize must be non-negative, got %d", cfg.MaxPoolSize)
	}
	if cfg.MaxRetry < 0 {
		return nil, fmt.Errorf("mongo: maxRetry must be non-negative, got %d", cfg.MaxRetry)
	}

	username := strings.TrimSpace(cfg.Username)
	uri := strings.TrimSpace(cfg.URI)

	var opts *options.ClientOptions
	if uri != "" {
		opts = options.Client().ApplyURI(uri)
		if err := opts.Validate(); err != nil {
			return nil, fmt.Errorf("mongo: invalid uri: %w", err)
		}
		if opts.Auth == nil && (username != "" || cfg.Password != "") {
			if username == "" {
				return nil, errors.New("mongo: username is required when password is set")
			}
			opts.SetAuth(options.Credential{
				Username:   username,
				Password:   cfg.Password,
				AuthSource: dbName,
			})
		}
	} else {
		if len(cfg.Address) == 0 {
			return nil, errors.New("mongo: either uri or address is required")
		}
		hosts := make([]string, 0, len(cfg.Address))
		for _, rawAddr := range cfg.Address {
			addr := strings.TrimSpace(rawAddr)
			if addr == "" {
				return nil, errors.New("mongo: address contains an empty entry")
			}
			if strings.Contains(addr, "://") || strings.ContainsAny(addr, " \t\r\n") {
				return nil, fmt.Errorf("mongo: invalid host address %q", addr)
			}
			hosts = append(hosts, addr)
		}
		opts = options.Client().SetHosts(hosts)
		if username != "" || cfg.Password != "" {
			if username == "" {
				return nil, errors.New("mongo: username is required when password is set")
			}
			opts.SetAuth(options.Credential{
				Username:   username,
				Password:   cfg.Password,
				AuthSource: dbName,
			})
		}
	}

	if cfg.MaxPoolSize > 0 {
		opts.SetMaxPoolSize(uint64(cfg.MaxPoolSize))
	}
	if err := opts.Validate(); err != nil {
		return nil, fmt.Errorf("mongo: validate options: %w", err)
	}
	return opts, nil
}

// NewClient initializes a MongoDB client from cfg and binds the configured database.
func NewClient(ctx context.Context, cfg config.MongoConfig) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opts, err := BuildClientOptions(cfg)
	if err != nil {
		return nil, err
	}
	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("mongo: connect: %w", err)
	}
	dbName := strings.TrimSpace(cfg.Database)
	return &Client{
		client:   client,
		database: client.Database(dbName),
		maxRetry: cfg.MaxRetry,
	}, nil
}

// Raw returns the underlying MongoDB driver client.
func (c *Client) Raw() *mongo.Client {
	if c == nil {
		return nil
	}
	return c.client
}

// Database returns the bound MongoDB database handle.
func (c *Client) Database() *mongo.Database {
	if c == nil {
		return nil
	}
	return c.database
}

// Ping verifies connectivity to the primary MongoDB node.
func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.client == nil {
		return errors.New("mongo: client is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return c.client.Ping(ctx, readpref.Primary())
}

// Close disconnects the underlying MongoDB client pool.
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.client == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return c.client.Disconnect(ctx)
}

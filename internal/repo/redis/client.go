// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/config"
)

// Client wraps a go-redis UniversalClient supporting both single-node and cluster deployments.
type Client struct {
	client      goredis.UniversalClient
	clusterMode bool
}

// BuildUniversalOptions validates cfg and returns go-redis UniversalOptions without dialing.
func BuildUniversalOptions(cfg config.RedisConfig) (*goredis.UniversalOptions, error) {
	if len(cfg.Address) == 0 {
		return nil, errors.New("redis: at least one address is required")
	}
	if cfg.DB < 0 {
		return nil, fmt.Errorf("redis: db must be non-negative, got %d", cfg.DB)
	}
	if cfg.MaxRetry < 0 {
		return nil, fmt.Errorf("redis: maxRetry must be non-negative, got %d", cfg.MaxRetry)
	}

	addrs := make([]string, 0, len(cfg.Address))
	for _, rawAddr := range cfg.Address {
		addr := strings.TrimSpace(rawAddr)
		if addr == "" {
			return nil, errors.New("redis: address contains an empty entry")
		}
		if strings.ContainsAny(addr, " \t\r\n") {
			return nil, fmt.Errorf("redis: invalid address %q", addr)
		}
		addrs = append(addrs, addr)
	}

	if !cfg.ClusterMode && len(addrs) != 1 {
		return nil, fmt.Errorf("redis: single-node mode requires exactly 1 address, got %d", len(addrs))
	}
	if cfg.ClusterMode && cfg.DB != 0 {
		return nil, fmt.Errorf("redis: clusterMode only supports db 0, got %d", cfg.DB)
	}

	return &goredis.UniversalOptions{
		Addrs:      addrs,
		Username:   strings.TrimSpace(cfg.Username),
		Password:   cfg.Password,
		DB:         cfg.DB,
		MaxRetries: cfg.MaxRetry,
	}, nil
}

// NewClient constructs a Redis client (single-node or ClusterClient when ClusterMode is true).
func NewClient(ctx context.Context, cfg config.RedisConfig) (*Client, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	opts, err := BuildUniversalOptions(cfg)
	if err != nil {
		return nil, err
	}

	var raw goredis.UniversalClient
	if cfg.ClusterMode {
		// Explicitly instantiate ClusterClient so single-seed cluster configs do not downgrade to single-node.
		raw = goredis.NewClusterClient(opts.Cluster())
	} else {
		raw = goredis.NewClient(opts.Simple())
	}

	return &Client{
		client:      raw,
		clusterMode: cfg.ClusterMode,
	}, nil
}

// Raw returns the underlying go-redis UniversalClient.
func (c *Client) Raw() goredis.UniversalClient {
	if c == nil {
		return nil
	}
	return c.client
}

// IsCluster reports whether the client was created in cluster mode.
func (c *Client) IsCluster() bool {
	return c != nil && c.clusterMode
}

// Ping verifies Redis connectivity.
func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.client == nil {
		return errors.New("redis: client is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return c.client.Ping(ctx).Err()
}

// Close closes the underlying Redis connection pool.
func (c *Client) Close() error {
	if c == nil || c.client == nil {
		return nil
	}
	return c.client.Close()
}

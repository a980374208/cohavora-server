// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"context"
	"testing"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/config"
)

func TestBuildUniversalOptionsValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  config.RedisConfig
	}{
		{
			name: "missing_address",
			cfg:  config.RedisConfig{},
		},
		{
			name: "empty_address_entry",
			cfg:  config.RedisConfig{Address: []string{" "}},
		},
		{
			name: "negative_db",
			cfg:  config.RedisConfig{Address: []string{"127.0.0.1:16379"}, DB: -1},
		},
		{
			name: "negative_max_retry",
			cfg:  config.RedisConfig{Address: []string{"127.0.0.1:16379"}, MaxRetry: -1},
		},
		{
			name: "multiple_addrs_without_cluster_mode",
			cfg:  config.RedisConfig{Address: []string{"127.0.0.1:16379", "127.0.0.1:16380"}, ClusterMode: false},
		},
		{
			name: "nonzero_db_in_cluster_mode",
			cfg:  config.RedisConfig{Address: []string{"127.0.0.1:7000"}, ClusterMode: true, DB: 2},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildUniversalOptions(tc.cfg); err == nil {
				t.Fatalf("BuildUniversalOptions(%+v) succeeded, want error", tc.cfg)
			}
			if _, err := NewClient(context.Background(), tc.cfg); err == nil {
				t.Fatalf("NewClient(%+v) succeeded, want error", tc.cfg)
			}
		})
	}
}

func TestBuildUniversalOptionsAndClientModes(t *testing.T) {
	singleCfg := config.RedisConfig{
		Address:  []string{" 127.0.0.1:16379 "},
		Username: " svc ",
		Password: "pw",
		DB:       3,
		MaxRetry: 7,
	}
	opts, err := BuildUniversalOptions(singleCfg)
	if err != nil {
		t.Fatalf("BuildUniversalOptions single failed: %v", err)
	}
	if len(opts.Addrs) != 1 || opts.Addrs[0] != "127.0.0.1:16379" {
		t.Fatalf("Addrs = %v, want [127.0.0.1:16379]", opts.Addrs)
	}
	if opts.Username != "svc" || opts.Password != "pw" || opts.DB != 3 || opts.MaxRetries != 7 {
		t.Fatalf("unexpected UniversalOptions: %+v", opts)
	}

	singleClient, err := NewClient(context.Background(), singleCfg)
	if err != nil {
		t.Fatalf("NewClient single failed: %v", err)
	}
	defer singleClient.Close()
	if singleClient.IsCluster() {
		t.Fatal("singleClient.IsCluster() = true, want false")
	}
	rawSingle, ok := singleClient.Raw().(*goredis.Client)
	if !ok {
		t.Fatalf("single Raw() type = %T, want *redis.Client", singleClient.Raw())
	}
	if rawSingle.Options().Addr != "127.0.0.1:16379" || rawSingle.Options().DB != 3 || rawSingle.Options().MaxRetries != 7 {
		t.Fatalf("single client options mismatch: %+v", rawSingle.Options())
	}

	// Single-seed cluster mode must still construct *goredis.ClusterClient.
	clusterCfg := config.RedisConfig{
		Address:     []string{"127.0.0.1:7000"},
		ClusterMode: true,
		Password:    "cluster-pw",
		MaxRetry:    5,
	}
	clusterClient, err := NewClient(context.Background(), clusterCfg)
	if err != nil {
		t.Fatalf("NewClient cluster failed: %v", err)
	}
	defer clusterClient.Close()
	if !clusterClient.IsCluster() {
		t.Fatal("clusterClient.IsCluster() = false, want true")
	}
	rawCluster, ok := clusterClient.Raw().(*goredis.ClusterClient)
	if !ok {
		t.Fatalf("cluster Raw() type = %T, want *redis.ClusterClient", clusterClient.Raw())
	}
	if len(rawCluster.Options().Addrs) != 1 || rawCluster.Options().Addrs[0] != "127.0.0.1:7000" {
		t.Fatalf("cluster Addrs = %v, want [127.0.0.1:7000]", rawCluster.Options().Addrs)
	}
}

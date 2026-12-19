// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"testing"
	"time"

	"github.com/a980374208/cohavora-server/internal/config"
)

func TestBuildClientOptionsValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  config.MongoConfig
	}{
		{
			name: "missing_database",
			cfg:  config.MongoConfig{Address: []string{"127.0.0.1:37017"}},
		},
		{
			name: "missing_uri_and_address",
			cfg:  config.MongoConfig{Database: "openmeeting_v1"},
		},
		{
			name: "empty_address_entry",
			cfg:  config.MongoConfig{Address: []string{"127.0.0.1:37017", "  "}, Database: "openmeeting_v1"},
		},
		{
			name: "uri_placed_in_address",
			cfg:  config.MongoConfig{Address: []string{"mongodb://127.0.0.1:27017"}, Database: "openmeeting_v1"},
		},
		{
			name: "password_without_username",
			cfg:  config.MongoConfig{Address: []string{"127.0.0.1:37017"}, Database: "openmeeting_v1", Password: "secret"},
		},
		{
			name: "negative_max_pool_size",
			cfg:  config.MongoConfig{Address: []string{"127.0.0.1:37017"}, Database: "openmeeting_v1", MaxPoolSize: -1},
		},
		{
			name: "negative_max_retry",
			cfg:  config.MongoConfig{Address: []string{"127.0.0.1:37017"}, Database: "openmeeting_v1", MaxRetry: -2},
		},
		{
			name: "invalid_uri",
			cfg:  config.MongoConfig{URI: "http://127.0.0.1:27017", Database: "openmeeting_v1"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildClientOptions(tc.cfg); err == nil {
				t.Fatalf("BuildClientOptions(%+v) succeeded, want error", tc.cfg)
			}
			if _, err := NewClient(context.Background(), tc.cfg); err == nil {
				t.Fatalf("NewClient(%+v) succeeded, want error", tc.cfg)
			}
		})
	}
}

func TestBuildClientOptionsHostsAndAuth(t *testing.T) {
	opts, err := BuildClientOptions(config.MongoConfig{
		Address:     []string{" 127.0.0.1:37017 ", "127.0.0.1:37018"},
		Database:    "openmeeting_v1",
		Username:    "openmeeting",
		Password:    "secret123",
		MaxPoolSize: 64,
		MaxRetry:    5,
	})
	if err != nil {
		t.Fatalf("BuildClientOptions failed: %v", err)
	}
	if len(opts.Hosts) != 2 || opts.Hosts[0] != "127.0.0.1:37017" || opts.Hosts[1] != "127.0.0.1:37018" {
		t.Fatalf("Hosts = %v, want [127.0.0.1:37017 127.0.0.1:37018]", opts.Hosts)
	}
	if opts.Auth == nil || opts.Auth.Username != "openmeeting" || opts.Auth.Password != "secret123" || opts.Auth.AuthSource != "openmeeting_v1" {
		t.Fatalf("Auth = %+v, want openmeeting/openmeeting_v1", opts.Auth)
	}
	if opts.MaxPoolSize == nil || *opts.MaxPoolSize != 64 {
		t.Fatalf("MaxPoolSize = %v, want 64", opts.MaxPoolSize)
	}
}

func TestBuildClientOptionsURI(t *testing.T) {
	opts, err := BuildClientOptions(config.MongoConfig{
		URI:         "mongodb://alice:pass@127.0.0.1:27017/openmeeting_v1",
		Database:    "openmeeting_v1",
		MaxPoolSize: 120,
	})
	if err != nil {
		t.Fatalf("BuildClientOptions URI failed: %v", err)
	}
	if opts.Auth == nil || opts.Auth.Username != "alice" || opts.Auth.AuthSource != "openmeeting_v1" {
		t.Fatalf("URI Auth = %+v, want alice/openmeeting_v1", opts.Auth)
	}
	if opts.MaxPoolSize == nil || *opts.MaxPoolSize != 120 {
		t.Fatalf("MaxPoolSize = %v, want 120", opts.MaxPoolSize)
	}
}

func TestNewClientDatabaseAndCloseWithoutNetwork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	client, err := NewClient(ctx, config.MongoConfig{
		Address:     []string{"127.0.0.1:37017"},
		Database:    "openmeeting_v1",
		MaxPoolSize: 10,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if client.Raw() == nil {
		t.Fatal("Raw() returned nil")
	}
	if client.Database() == nil || client.Database().Name() != "openmeeting_v1" {
		t.Fatalf("Database() = %v, want openmeeting_v1", client.Database())
	}
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Run once against an explicitly selected database. Dry run by default.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	mongorepo "github.com/a980374208/cohavora-server/internal/repo/mongo"
)

var mongoURIPattern = regexp.MustCompile(`mongodb(?:\+srv)?://[^\s"'<>]+`)

func main() {
	os.Exit(runCLI(os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

func runCLI(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cleanup-user-search", flag.ContinueOnError)
	fs.SetOutput(stderr)

	apply := fs.Bool("apply", false, "remove obsolete user ID search tokens")
	database := fs.String("database", "", "target database")
	configPath := fs.String("config", "", "optional path to YAML server configuration file")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	mongoCfg, err := resolveMongoConfig(*configPath, *database, getenv)
	if err != nil {
		if errors.Is(err, errMissingCLIArgs) {
			fmt.Fprintln(stderr, err.Error())
			return 2
		}
		fmt.Fprintf(stderr, "search cleanup failed: %s\n", safeErrorReason(err, mongoCfg.URI))
		return 1
	}

	if err := runCleanup(mongoCfg, *apply, stdout); err != nil {
		fmt.Fprintf(stderr, "search cleanup failed: %s\n", safeErrorReason(err, mongoCfg.URI))
		return 1
	}
	return 0
}

var errMissingCLIArgs = errors.New("set COHAVORA_MONGO_URI (or OPENMEETING_MONGO_URI) and -database, or pass -config")

func resolveMongoConfig(configPath, database string, getenv func(string) string) (config.MongoConfig, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	envURI := strings.TrimSpace(getenv("COHAVORA_MONGO_URI"))
	if envURI == "" {
		envURI = strings.TrimSpace(getenv("OPENMEETING_MONGO_URI"))
	}
	dbName := strings.TrimSpace(database)

	if strings.TrimSpace(configPath) != "" {
		cfg, err := config.Load(configPath)
		if err != nil {
			return config.MongoConfig{URI: envURI}, err
		}
		mongoCfg := cfg.Mongo
		if envURI != "" {
			mongoCfg.URI = envURI
		}
		if dbName != "" {
			mongoCfg.Database = dbName
		}
		return mongoCfg, nil
	}

	if envURI == "" || dbName == "" {
		return config.MongoConfig{URI: envURI, Database: dbName}, errMissingCLIArgs
	}
	return config.MongoConfig{
		URI:      envURI,
		Database: dbName,
	}, nil
}

func safeErrorReason(err error, uri string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if uri != "" {
		msg = strings.ReplaceAll(msg, uri, "<redacted-uri>")
		if parsed, parseErr := url.Parse(uri); parseErr == nil {
			if parsed.User != nil {
				if rawUser := parsed.User.String(); rawUser != "" {
					msg = strings.ReplaceAll(msg, rawUser, "<redacted-credentials>")
				}
				if pwd, ok := parsed.User.Password(); ok && pwd != "" {
					msg = strings.ReplaceAll(msg, pwd, "<redacted>")
				}
			}
			if parsed.Host != "" {
				msg = strings.ReplaceAll(msg, parsed.Host, "<redacted-host>")
			}
		}
	}
	return mongoURIPattern.ReplaceAllString(msg, "<redacted-uri>")
}

func runCleanup(mongoCfg config.MongoConfig, apply bool, out io.Writer) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	client, err := mongorepo.NewClient(ctx, mongoCfg)
	if err != nil {
		return err
	}
	defer client.Close(ctx)

	db := client.Database()
	users, err := mongorepo.FindLegacySearchTokenUsers(ctx, db)
	if err != nil {
		return err
	}
	return cleanupUsers(ctx, users, apply, out, func(ctx context.Context, user *model.User, remove []string) error {
		return mongorepo.PullLegacyUserIDTokens(ctx, db, user, remove)
	})
}

func cleanupUsers(
	ctx context.Context,
	users []*model.User,
	apply bool,
	out io.Writer,
	removeFn func(context.Context, *model.User, []string) error,
) error {
	count := 0
	for _, user := range users {
		remove := model.LegacyUserIDTokensToStrip(user)
		if len(remove) == 0 {
			continue
		}
		count++
		if !apply {
			continue
		}
		if err := removeFn(ctx, user, remove); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(out, "apply=%t candidates=%d\n", apply, count)
	return err
}

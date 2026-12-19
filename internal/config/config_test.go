// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultAndNormalized(t *testing.T) {
	cfg := Default()
	if cfg.Server.Public.Port != 11102 || cfg.Server.Admin.Port != 11022 || cfg.Server.Metrics.Port != 21100 {
		t.Fatalf("unexpected default ports: %+v", cfg.Server)
	}
	if !cfg.Server.Metrics.IsEnabled() {
		t.Fatal("expected metrics enabled by default")
	}
	if cfg.Auth.PublicToken.AccessExpireSeconds != 7200 || cfg.Auth.PublicToken.RefreshExpireDays != 30 {
		t.Fatalf("unexpected token defaults: %+v", cfg.Auth.PublicToken)
	}
	if cfg.Auth.PublicToken.MaxActiveSessions["web"] != 2 {
		t.Fatalf("unexpected maxActiveSessions defaults: %+v", cfg.Auth.PublicToken.MaxActiveSessions)
	}
	if cfg.LiveKit.JoinTokenExpireSeconds != 21600 || cfg.LiveKit.EmptyTimeoutSeconds != 300 {
		t.Fatalf("unexpected livekit defaults: %+v", cfg.LiveKit)
	}

	// Verify zero struct normalization populates defaults independently without aliasing maps.
	raw := (&Config{}).Normalized()
	raw.Auth.PublicToken.MaxActiveSessions["desktop"] = 9
	if cfg.Auth.PublicToken.MaxActiveSessions["desktop"] != 1 {
		t.Fatal("Normalized aliased MaxActiveSessions map")
	}
}

func TestTokenValidateSigningSecrets(t *testing.T) {
	valid := strings.Repeat("k", 32)
	invalidCases := []TokenConfig{
		{},
		{Secret: "too-short"},
		{Secret: strings.Repeat(" ", 40)},
		{Secret: valid, PreviousSecrets: []string{"short"}},
		{Secret: valid, PreviousSecrets: []string{""}},
	}
	for i, tc := range invalidCases {
		if tc.ValidateSigningSecrets() == nil {
			t.Fatalf("case %d: expected weak signing secret error", i)
		}
	}

	okCfg := TokenConfig{
		Secret:          valid,
		PreviousSecrets: []string{strings.Repeat("p", 32)},
	}
	if err := okCfg.ValidateSigningSecrets(); err != nil {
		t.Fatalf("expected valid secrets, got %v", err)
	}
}

func TestLoadAndEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "server.yml")
	yamlContent := `
server:
  public:
    port: 12102
  admin:
    port: 12022
    orgFounders:
      - "10000"
  metrics:
    enable: false
auth:
  publicToken:
    secret: "old-secret"
    maxActiveSessions:
      desktop: 3
mongo:
  address: ["127.0.0.1:27017"]
  database: "cohavora_test"
redis:
  address: ["127.0.0.1:6379"]
  db: 2
livekit:
  url: ["ws://lk.local:17880"]
  innerURL: "http://127.0.0.1:17883"
  signalListen: ":18880"
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}

	pubSecret := strings.Repeat("a", 32)
	admSecret := strings.Repeat("b", 32)
	t.Setenv("OPENMEETING_ORG_FOUNDERS", "10001, 10000, founder_x")
	t.Setenv("COHAVORA_PUBLIC_TOKEN_SECRET", pubSecret)
	t.Setenv("COHAVORA_ADMIN_TOKEN_SECRET", admSecret)
	t.Setenv("COHAVORA_MONGO_URI", "mongodb://user:pass@mongo.internal:27017/cohavora_test")
	t.Setenv("COHAVORA_REDIS_ADDR", "redis-a:6379, redis-b:6379")
	t.Setenv("COHAVORA_REDIS_PASSWORD", "redis-secret-pw")
	t.Setenv("COHAVORA_LIVEKIT_URL", "wss://rtc.example.com")
	t.Setenv("COHAVORA_LIVEKIT_INNER_URL", "http://livekit:7880")
	t.Setenv("COHAVORA_LIVEKIT_API_KEY", "lk-key-1")
	t.Setenv("COHAVORA_LIVEKIT_API_SECRET", "lk-secret-1")
	t.Setenv("COHAVORA_ALLOW_PUBLIC_REGISTER", "false")

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Server.Metrics.IsEnabled() {
		t.Fatal("expected metrics.enable=false to be preserved")
	}
	if cfg.Auth.PublicToken.Secret != pubSecret || cfg.Auth.AdminToken.Secret != admSecret {
		t.Fatalf("token secret env overrides failed: pub=%q adm=%q", cfg.Auth.PublicToken.Secret, cfg.Auth.AdminToken.Secret)
	}
	if len(cfg.Auth.PublicToken.MaxActiveSessions) != 1 || cfg.Auth.PublicToken.MaxActiveSessions["desktop"] != 3 {
		t.Fatalf("expected custom maxActiveSessions without default merge, got %+v", cfg.Auth.PublicToken.MaxActiveSessions)
	}
	if len(cfg.Server.Admin.OrgFounders) != 3 || cfg.Server.Admin.OrgFounders[0] != "10000" || cfg.Server.Admin.OrgFounders[2] != "founder_x" {
		t.Fatalf("unexpected orgFounders: %+v", cfg.Server.Admin.OrgFounders)
	}
	if cfg.Mongo.URI == "" || cfg.Redis.Password != "redis-secret-pw" || cfg.Redis.DB != 2 || len(cfg.Redis.Address) != 2 || cfg.Redis.Address[0] != "redis-a:6379" {
		t.Fatalf("unexpected mongo/redis overrides: mongo=%+v redis=%+v", cfg.Mongo, cfg.Redis)
	}
	if cfg.LiveKit.APIKey != "lk-key-1" || cfg.LiveKit.APISecret != "lk-secret-1" || cfg.LiveKit.InnerURL != "http://livekit:7880" || len(cfg.LiveKit.URL) != 1 || cfg.LiveKit.URL[0] != "wss://rtc.example.com" {
		t.Fatalf("unexpected livekit overrides: %+v", cfg.LiveKit)
	}
	if cfg.Server.Admin.IsPublicRegisterAllowed() {
		t.Fatal("expected COHAVORA_ALLOW_PUBLIC_REGISTER=false to disable public registration")
	}
	if err := cfg.Validate("all"); err != nil {
		t.Fatalf("expected loaded config to validate cleanly, got %v", err)
	}
}

func TestValidateModesAndFailures(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate("all"); err == nil {
		t.Fatal("expected default config with empty secrets to fail Validate(\"all\")")
	}
	if err := cfg.Validate("unknown-mode"); err == nil {
		t.Fatal("expected unsupported validation mode to fail")
	}

	cfg.Auth.PublicToken.Secret = strings.Repeat("p", 32)
	cfg.LiveKit.APIKey = "api-key"
	cfg.LiveKit.APISecret = "api-secret"
	if err := cfg.Validate("public"); err != nil {
		t.Fatalf("expected public validation to succeed: %v", err)
	}
	if err := cfg.Validate("admin"); err == nil {
		t.Fatal("expected admin validation to fail without adminToken secret")
	}

	cfg.Auth.AdminToken.Secret = strings.Repeat("a", 32)
	if err := cfg.Validate("admin"); err != nil {
		t.Fatalf("expected admin validation to succeed: %v", err)
	}

	cfg.Server.Admin.Port = cfg.Server.Public.Port
	if err := cfg.Validate("all"); err == nil {
		t.Fatal("expected duplicate listener port to fail validation")
	}

	cfg.Server.Admin.Port = 11022
	cfg.Server.Public.Port = 70000
	if err := cfg.Validate("public"); err == nil {
		t.Fatal("expected out-of-range port to fail validation")
	}
}

func TestExampleTemplateLoadsCleanly(t *testing.T) {
	examplePath := filepath.Join("..", "..", "config", "server.example.yml")
	cfg, err := Load(examplePath)
	if err != nil {
		t.Fatalf("Load(%s) failed: %v", examplePath, err)
	}
	if cfg.Auth.PublicToken.Secret != "" || cfg.Auth.AdminToken.Secret != "" {
		t.Fatal("example template must not commit token secrets")
	}
	if cfg.LiveKit.APIKey != "" || cfg.LiveKit.APISecret != "" {
		t.Fatal("example template must not commit livekit secrets")
	}
}

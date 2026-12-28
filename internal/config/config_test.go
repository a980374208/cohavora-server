// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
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

func TestProductionValidationGuardrails(t *testing.T) {
	baseProd := func() *Config {
		cfg := Default()
		cfg.Server.Environment = "production"
		cfg.Auth.PublicToken.Secret = strings.Repeat("p", 40)
		cfg.Auth.AdminToken.Secret = strings.Repeat("a", 40)
		cfg.Mongo.URI = "mongodb://appuser:strongpass@mongo:27017/openmeeting_v1?authSource=admin"
		cfg.Redis.Password = "strong-redis-password-2026"
		cfg.LiveKit.APIKey = "APILiveProdKey2026"
		cfg.LiveKit.APISecret = strings.Repeat("l", 40)
		return cfg
	}

	if err := baseProd().Validate("all"); err != nil {
		t.Fatalf("valid production config failed validation: %v", err)
	}

	// Shared public & admin JWT signing secret must fail in production.
	shared := baseProd()
	shared.Auth.AdminToken.Secret = shared.Auth.PublicToken.Secret
	if err := shared.Validate("all"); err == nil {
		t.Fatal("expected shared public/admin JWT secret to fail production validation")
	}

	// Dev placeholder secrets must fail in production.
	devPub := baseProd()
	devPub.Auth.PublicToken.Secret = "cohavora-dev-public-jwt-secret-change-in-production-32b"
	if err := devPub.Validate("all"); err == nil {
		t.Fatal("expected dev placeholder public token secret to fail production validation")
	}
	devRedis := baseProd()
	devRedis.Redis.Password = "cohavora_dev_redis"
	if err := devRedis.Validate("all"); err == nil {
		t.Fatal("expected dev placeholder redis password to fail production validation")
	}
	devLKKey := baseProd()
	devLKKey.LiveKit.APIKey = "APICohavoraDevKey"
	if err := devLKKey.Validate("all"); err == nil {
		t.Fatal("expected dev livekit apiKey to fail production validation")
	}
	shortLKSecret := baseProd()
	shortLKSecret.LiveKit.APISecret = "short-lk-secret"
	if err := shortLKSecret.Validate("all"); err == nil {
		t.Fatal("expected short livekit apiSecret to fail production validation")
	}

	// Missing Redis password must fail in production.
	noRedisAuth := baseProd()
	noRedisAuth.Redis.Password = ""
	if err := noRedisAuth.Validate("all"); err == nil {
		t.Fatal("expected empty redis password to fail production validation")
	}

	// Unauthenticated Mongo must fail in production.
	noMongoAuth := baseProd()
	noMongoAuth.Mongo.URI = "mongodb://mongo:27017/openmeeting_v1"
	if err := noMongoAuth.Validate("all"); err == nil {
		t.Fatal("expected unauthenticated mongo URI to fail production validation")
	}

	// Username/password fields or authMechanism URI satisfy Mongo authentication.
	fieldMongoAuth := baseProd()
	fieldMongoAuth.Mongo.URI = ""
	fieldMongoAuth.Mongo.Username = "cohavora"
	fieldMongoAuth.Mongo.Password = "strong-mongo-pass"
	if err := fieldMongoAuth.Validate("all"); err != nil {
		t.Fatalf("expected mongo username/password auth to pass production validation: %v", err)
	}
	x509MongoAuth := baseProd()
	x509MongoAuth.Mongo.URI = "mongodb://mongo:27017/openmeeting_v1?authMechanism=MONGODB-X509"
	if err := x509MongoAuth.Validate("all"); err != nil {
		t.Fatalf("expected mongo authMechanism URI to pass production validation: %v", err)
	}
}

func TestProdExampleAndComposeManifestSecurity(t *testing.T) {
	prodCfgPath := filepath.Join("..", "..", "config", "server.prod.example.yml")
	cfg, err := Load(prodCfgPath)
	if err != nil {
		t.Fatalf("Load(%s) failed: %v", prodCfgPath, err)
	}
	if !cfg.Server.IsProduction() {
		t.Fatal("server.prod.example.yml must set server.environment=production")
	}
	if cfg.Server.Admin.IsPublicRegisterAllowed() {
		t.Fatal("server.prod.example.yml must disable allowPublicRegister")
	}
	if cfg.Server.Public.ListenIP != "0.0.0.0" || cfg.Server.Admin.ListenIP != "0.0.0.0" || cfg.Server.Metrics.ListenIP != "0.0.0.0" {
		t.Fatalf("server.prod.example.yml should keep internal container listenIP 0.0.0.0, got %+v", cfg.Server)
	}
	if cfg.Auth.PublicToken.Secret != "" || cfg.Auth.AdminToken.Secret != "" || cfg.Redis.Password != "" || cfg.LiveKit.APIKey != "" || cfg.LiveKit.APISecret != "" {
		t.Fatal("server.prod.example.yml must not commit secrets")
	}

	composePath := filepath.Join("..", "..", "deployments", "docker-compose.prod.yml")
	rawCompose, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read %s failed: %v", composePath, err)
	}
	text := string(rawCompose)
	for _, forbidden := range []string{"cohavora_dev_redis", "APICohavoraDevKey", "CohavoraDevLiveKitSecret", "cohavora-dev-", "devkey"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("docker-compose.prod.yml contains dev placeholder %q", forbidden)
		}
	}

	var compose struct {
		Services map[string]struct {
			Entrypoint  []string `yaml:"entrypoint"`
			Command     []string `yaml:"command"`
			Ports       []string `yaml:"ports"`
			Volumes     []string `yaml:"volumes"`
			Healthcheck struct {
				Test []string `yaml:"test"`
			} `yaml:"healthcheck"`
		} `yaml:"services"`
		Volumes  map[string]any `yaml:"volumes"`
		Networks map[string]struct {
			Internal bool `yaml:"internal"`
		} `yaml:"networks"`
	}
	if err := yaml.Unmarshal(rawCompose, &compose); err != nil {
		t.Fatalf("unmarshal docker-compose.prod.yml failed: %v", err)
	}
	mongoSvc := compose.Services["mongo"]
	if len(mongoSvc.Ports) != 0 {
		t.Fatalf("prod mongo must not publish host ports: %v", mongoSvc.Ports)
	}
	mongoLaunch := strings.Join(append(append([]string(nil), mongoSvc.Entrypoint...), mongoSvc.Command...), "\n")
	for _, flag := range []string{"--auth", "--replSet", "--keyFile", "--bind_ip_all"} {
		if !strings.Contains(mongoLaunch, flag) {
			t.Fatalf("prod mongo entrypoint/command missing %q: %s", flag, mongoLaunch)
		}
	}
	var sawMongoConfigDB bool
	for _, v := range mongoSvc.Volumes {
		if v == "cohavora-mongo-prod-configdb:/data/configdb" {
			sawMongoConfigDB = true
		}
	}
	if !sawMongoConfigDB {
		t.Fatalf("prod mongo must mount cohavora-mongo-prod-configdb:/data/configdb for replica set keyfile, got %v", mongoSvc.Volumes)
	}
	if _, ok := compose.Volumes["cohavora-mongo-prod-configdb"]; !ok {
		t.Fatal("prod compose must declare top-level volume cohavora-mongo-prod-configdb")
	}
	mongoHC := strings.Join(mongoSvc.Healthcheck.Test, "\n")
	if !strings.Contains(mongoHC, "isWritablePrimary") || !strings.Contains(mongoHC, "rs.initiate") {
		t.Fatalf("prod mongo healthcheck must auto-initialize replica set and wait for isWritablePrimary, got: %s", mongoHC)
	}
	envExamplePath := filepath.Join("..", "..", "deployments", ".env.prod.example")
	rawEnvExample, err := os.ReadFile(envExamplePath)
	if err != nil {
		t.Fatalf("read %s failed: %v", envExamplePath, err)
	}
	envExampleText := string(rawEnvExample)
	for _, required := range []string{"replicaSet=rs0", "COHAVORA_MONGO_REPLICA_SET", "COHAVORA_LIVEKIT_UDP_PORT", "COHAVORA_LIVEKIT_TCP_PORT"} {
		if !strings.Contains(envExampleText, required) {
			t.Fatalf("deployments/.env.prod.example missing %q", required)
		}
	}
	if strings.Contains(envExampleText, "COHAVORA_LIVEKIT_UDP_PORT_RANGE") {
		t.Fatal("deployments/.env.prod.example must use single-port UDP mux COHAVORA_LIVEKIT_UDP_PORT instead of legacy COHAVORA_LIVEKIT_UDP_PORT_RANGE")
	}
	if len(compose.Services["redis"].Ports) != 0 {
		t.Fatalf("prod redis must not publish host ports: %v", compose.Services["redis"].Ports)
	}
	if !compose.Networks["cohavora_internal"].Internal {
		t.Fatal("prod cohavora_internal network must set internal: true")
	}
	var sawLiveKitTCPMux, sawLiveKitUDPMux bool
	for _, p := range compose.Services["livekit"].Ports {
		if strings.Contains(p, "7880") {
			t.Fatalf("prod livekit must not publish raw signaling port 7880: %q", p)
		}
		if strings.Contains(p, "50000-50100") || strings.Contains(p, "UDP_PORT_RANGE") {
			t.Fatalf("prod livekit must not use legacy 101-port range mapping: %q", p)
		}
		if p == "${COHAVORA_LIVEKIT_TCP_PORT:-7881}:${COHAVORA_LIVEKIT_TCP_PORT:-7881}/tcp" {
			sawLiveKitTCPMux = true
		}
		if p == "${COHAVORA_LIVEKIT_UDP_PORT:-7882}:${COHAVORA_LIVEKIT_UDP_PORT:-7882}/udp" {
			sawLiveKitUDPMux = true
		}
	}
	if !sawLiveKitTCPMux || !sawLiveKitUDPMux {
		t.Fatalf("prod livekit must map 1:1 configurable TCP and single-port UDP mux ports, got %v", compose.Services["livekit"].Ports)
	}
	var sawAdminLoopback, sawMetricsLoopback bool
	for _, p := range compose.Services["cohavora-server"].Ports {
		if p == "127.0.0.1:11022:11022" {
			sawAdminLoopback = true
		}
		if p == "127.0.0.1:21100:21100" {
			sawMetricsLoopback = true
		}
	}
	if !sawAdminLoopback || !sawMetricsLoopback {
		t.Fatalf("prod cohavora-server must bind admin/metrics to 127.0.0.1, got %v", compose.Services["cohavora-server"].Ports)
	}

	lkPath := filepath.Join("..", "..", "deployments", "livekit.prod.yaml")
	rawLK, err := os.ReadFile(lkPath)
	if err != nil {
		t.Fatalf("read %s failed: %v", lkPath, err)
	}
	var lkDoc map[string]any
	if err := yaml.Unmarshal(rawLK, &lkDoc); err != nil {
		t.Fatalf("unmarshal livekit.prod.yaml failed: %v", err)
	}
	if _, hasKeys := lkDoc["keys"]; hasKeys {
		t.Fatal("livekit.prod.yaml must not embed static keys")
	}
	roomSection, _ := lkDoc["room"].(map[string]any)
	if autoCreate, ok := roomSection["auto_create"].(bool); !ok || autoCreate {
		t.Fatalf("livekit.prod.yaml room.auto_create must be explicitly false, got %v", roomSection["auto_create"])
	}
	rtcSection, _ := lkDoc["rtc"].(map[string]any)
	if rtcSection["udp_port"] != 7882 || rtcSection["tcp_port"] != 7881 {
		t.Fatalf("livekit.prod.yaml rtc must configure single-port mux tcp_port=7881 and udp_port=7882, got %v", rtcSection)
	}
	if _, hasStart := rtcSection["port_range_start"]; hasStart {
		t.Fatalf("livekit.prod.yaml rtc must not set legacy port_range_start: %v", rtcSection)
	}
	if _, hasEnd := rtcSection["port_range_end"]; hasEnd {
		t.Fatalf("livekit.prod.yaml rtc must not set legacy port_range_end: %v", rtcSection)
	}
	whSection, _ := lkDoc["webhook"].(map[string]any)
	whKey, _ := whSection["api_key"].(string)
	if strings.TrimSpace(whKey) == "" {
		t.Fatal("livekit.prod.yaml webhook.api_key must be configured to prevent ErrWebHookMissingAPIKey boot loop")
	}

	t.Setenv("COHAVORA_PUBLIC_TRUSTED_PROXIES", "127.0.0.1, 172.18.0.0/16")
	t.Setenv("COHAVORA_ADMIN_TRUSTED_PROXIES", "127.0.0.1")
	cfgWithProxies, err := Load(prodCfgPath)
	if err != nil {
		t.Fatalf("Load(%s) with proxy env overrides failed: %v", prodCfgPath, err)
	}
	if len(cfgWithProxies.Server.Public.TrustedProxies) != 2 || cfgWithProxies.Server.Public.TrustedProxies[1] != "172.18.0.0/16" {
		t.Fatalf("unexpected public trustedProxies env override: %v", cfgWithProxies.Server.Public.TrustedProxies)
	}
	if len(cfgWithProxies.Server.Admin.TrustedProxies) != 1 || cfgWithProxies.Server.Admin.TrustedProxies[0] != "127.0.0.1" {
		t.Fatalf("unexpected admin trustedProxies env override: %v", cfgWithProxies.Server.Admin.TrustedProxies)
	}
	if !IsLoopbackListenIP("127.0.0.1") || !IsLoopbackListenIP("::1") || !IsLoopbackListenIP("localhost") || IsLoopbackListenIP("0.0.0.0") {
		t.Fatal("unexpected IsLoopbackListenIP classification")
	}
}

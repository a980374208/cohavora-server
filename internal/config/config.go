// SPDX-License-Identifier: Apache-2.0

package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	minSigningSecretBytes = 32

	defaultListenIP   = "0.0.0.0"
	defaultPublicPort = 11102
	defaultAdminPort  = 11022
	defaultMetricPort = 21100

	defaultAccessExpireSec       = 7200
	defaultRefreshExpireDays     = 30
	defaultMaxSessionLifeDays    = 180
	defaultRefreshGraceSec       = 60
	defaultAccessVersionGraceSec = 30

	defaultMongoAddr        = "localhost:37017"
	defaultMongoDatabase    = "openmeeting_v1"
	defaultMongoMaxPoolSize = 100
	defaultMongoMaxRetry    = 10

	defaultRedisAddr     = "localhost:16379"
	defaultRedisMaxRetry = 10

	defaultLiveKitInnerURL      = "http://127.0.0.1:17883"
	defaultLiveKitSignalListen  = ":17880"
	defaultLiveKitJoinTokenSec  = 21600
	defaultLiveKitEmptyTimeout  = 300
	defaultPushTimeoutSec       = 5
	defaultLogRotationHours     = 24
	defaultLogRemainRotateCount = 7
	defaultLogLevel             = 4
)

// Config holds the unified single-binary configuration for cohavora-server.
type Config struct {
	Server  ServerConfig  `yaml:"server"`
	Auth    AuthConfig    `yaml:"auth"`
	Mongo   MongoConfig   `yaml:"mongo"`
	Redis   RedisConfig   `yaml:"redis"`
	LiveKit LiveKitConfig `yaml:"livekit"`
	Push    PushConfig    `yaml:"push"`
	Log     LogConfig     `yaml:"log"`
}

// ServerConfig configures public, admin, and Prometheus HTTP listeners.
type ServerConfig struct {
	Environment string              `yaml:"environment"`
	Public      ListenerConfig      `yaml:"public"`
	Admin       AdminListenerConfig `yaml:"admin"`
	Metrics     MetricsConfig       `yaml:"metrics"`
}

// IsProduction reports whether the server is configured for production mode.
func (s ServerConfig) IsProduction() bool {
	switch strings.ToLower(strings.TrimSpace(s.Environment)) {
	case "production", "prod":
		return true
	default:
		return false
	}
}

// ListenerConfig describes a standard HTTP listener and proxy trust list.
type ListenerConfig struct {
	ListenIP       string   `yaml:"listenIP"`
	Port           int      `yaml:"port"`
	TrustedProxies []string `yaml:"trustedProxies"`
	I18nDir        string   `yaml:"i18nDir"`
}

// AdminListenerConfig configures the embedded admin API listener and founder allowlist.
type AdminListenerConfig struct {
	ListenIP            string   `yaml:"listenIP"`
	Port                int      `yaml:"port"`
	TrustedProxies      []string `yaml:"trustedProxies"`
	OrgFounders         []string `yaml:"orgFounders"`
	AllowPublicRegister *bool    `yaml:"allowPublicRegister"`
}

// IsPublicRegisterAllowed reports whether unauthenticated POST /admin/user/register is enabled (defaults to true).
func (a AdminListenerConfig) IsPublicRegisterAllowed() bool {
	return a.AllowPublicRegister == nil || *a.AllowPublicRegister
}

// MetricsConfig configures the isolated Prometheus /metrics listener.
type MetricsConfig struct {
	Enable   *bool  `yaml:"enable"`
	ListenIP string `yaml:"listenIP"`
	Port     int    `yaml:"port"`
}

// IsEnabled reports whether metrics exposition is enabled (defaults to true).
func (m MetricsConfig) IsEnabled() bool {
	return m.Enable == nil || *m.Enable
}

// AuthConfig configures JWT token settings for public and admin surfaces.
type AuthConfig struct {
	PublicToken TokenConfig `yaml:"publicToken"`
	AdminToken  TokenConfig `yaml:"adminToken"`
}

// TokenConfig configures JWT signing keys, rotation keys, and session lifetimes.
type TokenConfig struct {
	Secret                    string         `yaml:"secret"`
	PreviousSecrets           []string       `yaml:"previousSecrets"`
	Expire                    int            `yaml:"expire"`
	AccessExpireSeconds       int            `yaml:"accessExpireSeconds"`
	RefreshExpireDays         int            `yaml:"refreshExpireDays"`
	MaxSessionLifetimeDays    int            `yaml:"maxSessionLifetimeDays"`
	RefreshGraceSeconds       int            `yaml:"refreshGraceSeconds"`
	AccessVersionGraceSeconds int            `yaml:"accessVersionGraceSeconds"`
	MaxActiveSessions         map[string]int `yaml:"maxActiveSessions"`
}

// ValidateSigningSecrets verifies that primary and previous signing keys meet minimum entropy length.
func (t TokenConfig) ValidateSigningSecrets() error {
	keys := make([]string, 0, 1+len(t.PreviousSecrets))
	keys = append(keys, t.Secret)
	keys = append(keys, t.PreviousSecrets...)
	for _, key := range keys {
		if len(strings.TrimSpace(key)) < minSigningSecretBytes {
			return fmt.Errorf("jwt signing secret must contain at least %d non-whitespace bytes", minSigningSecretBytes)
		}
	}
	return nil
}

// Normalized returns a copy of TokenConfig with zero/non-positive fields populated with defaults.
func (t TokenConfig) Normalized(fallbackDays int) TokenConfig {
	out := t
	if out.Expire <= 0 {
		if fallbackDays > 0 {
			out.Expire = fallbackDays
		} else {
			out.Expire = 1
		}
	}
	if out.AccessExpireSeconds <= 0 {
		out.AccessExpireSeconds = defaultAccessExpireSec
	}
	if out.RefreshExpireDays <= 0 {
		out.RefreshExpireDays = defaultRefreshExpireDays
	}
	if out.MaxSessionLifetimeDays <= 0 {
		out.MaxSessionLifetimeDays = defaultMaxSessionLifeDays
	}
	if out.RefreshGraceSeconds <= 0 {
		out.RefreshGraceSeconds = defaultRefreshGraceSec
	}
	if out.AccessVersionGraceSeconds <= 0 {
		out.AccessVersionGraceSeconds = defaultAccessVersionGraceSec
	}
	if t.PreviousSecrets != nil {
		out.PreviousSecrets = append([]string(nil), t.PreviousSecrets...)
	}
	if len(t.MaxActiveSessions) == 0 {
		out.MaxActiveSessions = map[string]int{
			"desktop": 1,
			"mobile":  1,
			"web":     2,
		}
	} else {
		cloned := make(map[string]int, len(t.MaxActiveSessions))
		for k, v := range t.MaxActiveSessions {
			cloned[k] = v
		}
		out.MaxActiveSessions = cloned
	}
	return out
}

// MongoConfig configures MongoDB connectivity.
type MongoConfig struct {
	URI         string   `yaml:"uri"`
	Address     []string `yaml:"address"`
	Database    string   `yaml:"database"`
	Username    string   `yaml:"username"`
	Password    string   `yaml:"password"`
	MaxPoolSize int      `yaml:"maxPoolSize"`
	MaxRetry    int      `yaml:"maxRetry"`
}

// RedisConfig configures Redis connectivity.
type RedisConfig struct {
	Address        []string `yaml:"address"`
	Username       string   `yaml:"username"`
	Password       string   `yaml:"password"`
	EnablePipeline bool     `yaml:"enablePipeline"`
	ClusterMode    bool     `yaml:"clusterMode"`
	DB             int      `yaml:"db"`
	MaxRetry       int      `yaml:"maxRetry"`
}

// LiveKitConfig configures LiveKit API access and signaling admission proxy.
type LiveKitConfig struct {
	URL                    []string `yaml:"url"`
	InnerURL               string   `yaml:"innerURL"`
	SignalListen           string   `yaml:"signalListen"`
	SignalVersions         []string `yaml:"signalVersions"`
	APIKey                 string   `yaml:"apiKey"`
	APISecret              string   `yaml:"apiSecret"`
	JoinTokenExpireSeconds int      `yaml:"joinTokenExpireSeconds"`
	EmptyTimeoutSeconds    uint32   `yaml:"emptyTimeoutSeconds"`
}

// PushConfig configures optional out-of-band mobile push wakeup channels.
type PushConfig struct {
	Enable     bool               `yaml:"enable"`
	TimeoutSec int                `yaml:"timeoutSec"`
	MiPush     MiPushConfig       `yaml:"mipush"`
	FCM        FCMConfig          `yaml:"fcm"`
	Webhook    WebhookPushConfig  `yaml:"webhook"`
	HMS        ReservedPushConfig `yaml:"hms"`
	OPPO       ReservedPushConfig `yaml:"oppo"`
	Vivo       ReservedPushConfig `yaml:"vivo"`
	Honor      ReservedPushConfig `yaml:"honor"`
	APNsVoIP   ReservedPushConfig `yaml:"apnsVoip"`
	OHOSPush   ReservedPushConfig `yaml:"ohosPush"`
}

// MiPushConfig configures Xiaomi push credentials.
type MiPushConfig struct {
	Enable      bool   `yaml:"enable"`
	AppSecret   string `yaml:"appSecret"`
	PackageName string `yaml:"packageName"`
	Endpoint    string `yaml:"endpoint"`
	ChannelID   string `yaml:"channelID"`
}

// FCMConfig configures Firebase Cloud Messaging settings.
type FCMConfig struct {
	Enable             bool   `yaml:"enable"`
	ProjectID          string `yaml:"projectID"`
	ServiceAccountFile string `yaml:"serviceAccountFile"`
	ServiceAccountJSON string `yaml:"serviceAccountJSON"`
	TokenURI           string `yaml:"tokenURI"`
	EndpointBase       string `yaml:"endpointBase"`
}

// WebhookPushConfig configures custom HTTP webhook push delivery.
type WebhookPushConfig struct {
	Enable bool   `yaml:"enable"`
	URL    string `yaml:"url"`
	Secret string `yaml:"secret"`
}

// ReservedPushConfig represents a vendor push channel reserved for future expansion.
type ReservedPushConfig struct {
	Enable bool `yaml:"enable"`
}

// LogConfig configures zap logging behavior.
type LogConfig struct {
	StorageLocation     string `yaml:"storageLocation"`
	RotationTime        uint   `yaml:"rotationTime"`
	RemainRotationCount uint   `yaml:"remainRotationCount"`
	RemainLogLevel      int    `yaml:"remainLogLevel"`
	IsStdout            bool   `yaml:"isStdout"`
	IsJson              bool   `yaml:"isJson"`
	IsSimplify          bool   `yaml:"isSimplify"`
	WithStack           bool   `yaml:"withStack"`
}

func boolPtr(v bool) *bool {
	return &v
}

// Default returns a Config populated with safe default values and empty secrets.
func Default() *Config {
	cfg := &Config{
		Server: ServerConfig{
			Public: ListenerConfig{
				ListenIP: defaultListenIP,
				Port:     defaultPublicPort,
			},
			Admin: AdminListenerConfig{
				ListenIP:            defaultListenIP,
				Port:                defaultAdminPort,
				AllowPublicRegister: boolPtr(true),
			},
			Metrics: MetricsConfig{
				Enable:   boolPtr(true),
				ListenIP: defaultListenIP,
				Port:     defaultMetricPort,
			},
		},
		Mongo: MongoConfig{
			Address:     []string{defaultMongoAddr},
			Database:    defaultMongoDatabase,
			MaxPoolSize: defaultMongoMaxPoolSize,
			MaxRetry:    defaultMongoMaxRetry,
		},
		Redis: RedisConfig{
			Address:  []string{defaultRedisAddr},
			MaxRetry: defaultRedisMaxRetry,
		},
		LiveKit: LiveKitConfig{
			URL:                    []string{"ws://127.0.0.1:17880"},
			InnerURL:               defaultLiveKitInnerURL,
			SignalListen:           defaultLiveKitSignalListen,
			SignalVersions:         []string{"v0", "v1"},
			JoinTokenExpireSeconds: defaultLiveKitJoinTokenSec,
			EmptyTimeoutSeconds:    defaultLiveKitEmptyTimeout,
		},
		Push: PushConfig{
			TimeoutSec: defaultPushTimeoutSec,
		},
		Log: LogConfig{
			StorageLocation:     "./logs/",
			RotationTime:        defaultLogRotationHours,
			RemainRotationCount: defaultLogRemainRotateCount,
			RemainLogLevel:      defaultLogLevel,
			IsStdout:            true,
			IsSimplify:          true,
		},
	}
	return cfg.Normalized()
}

// Load reads YAML configuration from path, overlays environment variables, and returns a normalized Config.
func Load(path string) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("config path is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	cfg := Default()
	// Reset slice/map defaults so YAML explicitly overrides rather than merging into defaults.
	cfg.Auth.PublicToken.MaxActiveSessions = nil
	cfg.Auth.AdminToken.MaxActiveSessions = nil
	cfg.Mongo.Address = nil
	cfg.Redis.Address = nil
	cfg.LiveKit.URL = nil
	cfg.LiveKit.SignalVersions = nil

	if err := yaml.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config %q: %w", path, err)
	}

	cfg.applyEnvOverrides()
	return cfg.Normalized(), nil
}

func (c *Config) applyEnvOverrides() {
	if v := strings.TrimSpace(os.Getenv("COHAVORA_ENV")); v != "" {
		c.Server.Environment = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_PUBLIC_TRUSTED_PROXIES")); v != "" {
		if proxies := appendUniqueCSV(nil, v); len(proxies) > 0 {
			c.Server.Public.TrustedProxies = proxies
		}
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_PUBLIC_I18N_DIR")); v != "" {
		c.Server.Public.I18nDir = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_ADMIN_TRUSTED_PROXIES")); v != "" {
		if proxies := appendUniqueCSV(nil, v); len(proxies) > 0 {
			c.Server.Admin.TrustedProxies = proxies
		}
	}
	if founders := strings.TrimSpace(os.Getenv("OPENMEETING_ORG_FOUNDERS")); founders != "" {
		c.Server.Admin.OrgFounders = appendUniqueCSV(c.Server.Admin.OrgFounders, founders)
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_PUBLIC_TOKEN_SECRET")); v != "" {
		c.Auth.PublicToken.Secret = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_ADMIN_TOKEN_SECRET")); v != "" {
		c.Auth.AdminToken.Secret = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_MONGO_URI")); v != "" {
		c.Mongo.URI = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_MONGO_USERNAME")); v != "" {
		c.Mongo.Username = v
	}
	if v := os.Getenv("COHAVORA_MONGO_PASSWORD"); strings.TrimSpace(v) != "" {
		c.Mongo.Password = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_REDIS_ADDR")); v != "" {
		if addrs := appendUniqueCSV(nil, v); len(addrs) > 0 {
			c.Redis.Address = addrs
		}
	}
	if v := os.Getenv("COHAVORA_REDIS_PASSWORD"); strings.TrimSpace(v) != "" {
		c.Redis.Password = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_LIVEKIT_URL")); v != "" {
		if urls := appendUniqueCSV(nil, v); len(urls) > 0 {
			c.LiveKit.URL = urls
		}
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_LIVEKIT_INNER_URL")); v != "" {
		c.LiveKit.InnerURL = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_LIVEKIT_API_KEY")); v != "" {
		c.LiveKit.APIKey = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_LIVEKIT_API_SECRET")); v != "" {
		c.LiveKit.APISecret = v
	}
	if v := strings.TrimSpace(os.Getenv("COHAVORA_ALLOW_PUBLIC_REGISTER")); v != "" {
		if b, ok := parseEnvBool(v); ok {
			c.Server.Admin.AllowPublicRegister = boolPtr(b)
		}
	}
}

func parseEnvBool(raw string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off":
		return false, true
	default:
		return false, false
	}
}

func appendUniqueCSV(existing []string, csv string) []string {
	seen := make(map[string]struct{}, len(existing))
	out := make([]string, 0, len(existing)+4)
	for _, item := range existing {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; !ok {
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	for _, part := range strings.Split(csv, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; !ok {
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

// Normalized returns a defensive copy with empty defaults populated.
// Out-of-range explicit negative/overflow values are preserved so Validate catches them.
func (c *Config) Normalized() *Config {
	if c == nil {
		return Default()
	}
	out := *c

	out.Server.Public.TrustedProxies = cloneStrings(c.Server.Public.TrustedProxies)
	out.Server.Public.I18nDir = strings.TrimSpace(c.Server.Public.I18nDir)
	out.Server.Admin.TrustedProxies = cloneStrings(c.Server.Admin.TrustedProxies)
	out.Server.Admin.OrgFounders = cleanNonEmptyStrings(c.Server.Admin.OrgFounders)

	if strings.TrimSpace(out.Server.Public.ListenIP) == "" {
		out.Server.Public.ListenIP = defaultListenIP
	}
	if out.Server.Public.Port == 0 {
		out.Server.Public.Port = defaultPublicPort
	}

	if strings.TrimSpace(out.Server.Admin.ListenIP) == "" {
		out.Server.Admin.ListenIP = defaultListenIP
	}
	if out.Server.Admin.Port == 0 {
		out.Server.Admin.Port = defaultAdminPort
	}
	if out.Server.Admin.AllowPublicRegister == nil {
		out.Server.Admin.AllowPublicRegister = boolPtr(true)
	} else {
		out.Server.Admin.AllowPublicRegister = boolPtr(*out.Server.Admin.AllowPublicRegister)
	}

	if out.Server.Metrics.Enable == nil {
		out.Server.Metrics.Enable = boolPtr(true)
	} else {
		out.Server.Metrics.Enable = boolPtr(*out.Server.Metrics.Enable)
	}
	if strings.TrimSpace(out.Server.Metrics.ListenIP) == "" {
		out.Server.Metrics.ListenIP = defaultListenIP
	}
	if out.Server.Metrics.Port == 0 {
		out.Server.Metrics.Port = defaultMetricPort
	}

	out.Auth.PublicToken = out.Auth.PublicToken.Normalized(1)
	out.Auth.AdminToken = out.Auth.AdminToken.Normalized(1)

	out.Mongo.Address = cloneStrings(c.Mongo.Address)
	if strings.TrimSpace(out.Mongo.URI) == "" && len(out.Mongo.Address) == 0 {
		out.Mongo.Address = []string{defaultMongoAddr}
	}
	if strings.TrimSpace(out.Mongo.Database) == "" {
		out.Mongo.Database = defaultMongoDatabase
	}
	if out.Mongo.MaxPoolSize == 0 {
		out.Mongo.MaxPoolSize = defaultMongoMaxPoolSize
	}
	if out.Mongo.MaxRetry == 0 {
		out.Mongo.MaxRetry = defaultMongoMaxRetry
	}

	out.Redis.Address = cloneStrings(c.Redis.Address)
	if len(out.Redis.Address) == 0 {
		out.Redis.Address = []string{defaultRedisAddr}
	}
	if out.Redis.MaxRetry == 0 {
		out.Redis.MaxRetry = defaultRedisMaxRetry
	}

	out.LiveKit.URL = cloneStrings(c.LiveKit.URL)
	out.LiveKit.SignalVersions = cloneStrings(c.LiveKit.SignalVersions)
	if strings.TrimSpace(out.LiveKit.InnerURL) == "" {
		out.LiveKit.InnerURL = defaultLiveKitInnerURL
	}
	if strings.TrimSpace(out.LiveKit.SignalListen) == "" {
		out.LiveKit.SignalListen = defaultLiveKitSignalListen
	}
	if len(out.LiveKit.SignalVersions) == 0 {
		out.LiveKit.SignalVersions = []string{"v0", "v1"}
	}
	if out.LiveKit.JoinTokenExpireSeconds == 0 {
		out.LiveKit.JoinTokenExpireSeconds = defaultLiveKitJoinTokenSec
	}
	if out.LiveKit.EmptyTimeoutSeconds == 0 {
		out.LiveKit.EmptyTimeoutSeconds = defaultLiveKitEmptyTimeout
	}

	if out.Push.TimeoutSec == 0 {
		out.Push.TimeoutSec = defaultPushTimeoutSec
	}

	if out.Log.RotationTime == 0 {
		out.Log.RotationTime = defaultLogRotationHours
	}
	if out.Log.RemainRotationCount == 0 {
		out.Log.RemainRotationCount = defaultLogRemainRotateCount
	}
	if out.Log.RemainLogLevel == 0 {
		out.Log.RemainLogLevel = defaultLogLevel
	}

	return &out
}

// Validate checks configuration consistency and required secrets for the selected runtime mode.
// Supported modes: "", "all", "server", "public", "api", "admin", "signal", "rtc", "livekit".
func (c *Config) Validate(mode string) error {
	if c == nil {
		return errors.New("config is nil")
	}
	norm := c.Normalized()

	m := strings.ToLower(strings.TrimSpace(mode))
	var needPublic, needAdmin, needSignal, needMongo, needRedis, needLiveKit bool
	switch m {
	case "", "all", "server":
		needPublic = true
		needAdmin = true
		needSignal = true
		needMongo = true
		needRedis = true
		needLiveKit = true
	case "public", "api":
		needPublic = true
		needSignal = true
		needMongo = true
		needRedis = true
		needLiveKit = true
	case "admin":
		needAdmin = true
		needMongo = true
		needRedis = true
	case "signal", "rtc", "livekit":
		needSignal = true
		needRedis = true
		needLiveKit = true
	default:
		return fmt.Errorf("unsupported validation mode %q", mode)
	}

	activePorts := make(map[int]string)
	registerPort := func(name string, port int) error {
		if port < 1 || port > 65535 {
			return fmt.Errorf("%s port %d must be between 1 and 65535", name, port)
		}
		if prev, exists := activePorts[port]; exists {
			return fmt.Errorf("%s port %d conflicts with %s", name, port, prev)
		}
		activePorts[port] = name
		return nil
	}

	if needPublic {
		if err := registerPort("server.public", norm.Server.Public.Port); err != nil {
			return err
		}
		if strings.ContainsRune(norm.Server.Public.I18nDir, '\x00') {
			return errors.New("server.public.i18nDir must not contain NUL bytes")
		}
		if err := norm.Auth.PublicToken.ValidateSigningSecrets(); err != nil {
			return fmt.Errorf("auth.publicToken: %w", err)
		}
	}
	if needAdmin {
		if err := registerPort("server.admin", norm.Server.Admin.Port); err != nil {
			return err
		}
		if err := norm.Auth.AdminToken.ValidateSigningSecrets(); err != nil {
			return fmt.Errorf("auth.adminToken: %w", err)
		}
	}
	if norm.Server.Metrics.IsEnabled() {
		if err := registerPort("server.metrics", norm.Server.Metrics.Port); err != nil {
			return err
		}
	}

	if needMongo {
		if strings.TrimSpace(norm.Mongo.URI) == "" && len(norm.Mongo.Address) == 0 {
			return errors.New("mongo.uri or mongo.address is required")
		}
		if strings.TrimSpace(norm.Mongo.Database) == "" {
			return errors.New("mongo.database is required")
		}
		if norm.Mongo.MaxPoolSize <= 0 {
			return errors.New("mongo.maxPoolSize must be positive")
		}
		if norm.Mongo.MaxRetry < 0 {
			return errors.New("mongo.maxRetry must be non-negative")
		}
	}

	if needRedis {
		if len(norm.Redis.Address) == 0 {
			return errors.New("redis.address is required")
		}
		if norm.Redis.MaxRetry < 0 {
			return errors.New("redis.maxRetry must be non-negative")
		}
	}

	if needLiveKit {
		if strings.TrimSpace(norm.LiveKit.InnerURL) == "" {
			return errors.New("livekit.innerURL is required")
		}
		if strings.TrimSpace(norm.LiveKit.APIKey) == "" {
			return errors.New("livekit.apiKey is required")
		}
		if strings.TrimSpace(norm.LiveKit.APISecret) == "" {
			return errors.New("livekit.apiSecret is required")
		}
	}

	if needSignal {
		if strings.TrimSpace(norm.LiveKit.SignalListen) == "" {
			return errors.New("livekit.signalListen is required")
		}
		if port, ok := parseListenPort(norm.LiveKit.SignalListen); ok {
			if err := registerPort("livekit.signalListen", port); err != nil {
				return err
			}
		} else {
			return fmt.Errorf("livekit.signalListen %q must include a valid port", norm.LiveKit.SignalListen)
		}
	}

	if norm.Server.IsProduction() {
		if err := validateProductionGuardrails(norm, needPublic, needAdmin, needMongo, needRedis, needLiveKit); err != nil {
			return err
		}
	}

	return nil
}

func validateProductionGuardrails(norm *Config, needPublic, needAdmin, needMongo, needRedis, needLiveKit bool) error {
	if needPublic {
		if err := rejectDevTokenSecrets("auth.publicToken", norm.Auth.PublicToken); err != nil {
			return err
		}
	}
	if needAdmin {
		if err := rejectDevTokenSecrets("auth.adminToken", norm.Auth.AdminToken); err != nil {
			return err
		}
	}
	if needPublic && needAdmin {
		pubSet := make(map[string]struct{}, 1+len(norm.Auth.PublicToken.PreviousSecrets))
		pubSet[strings.TrimSpace(norm.Auth.PublicToken.Secret)] = struct{}{}
		for _, prev := range norm.Auth.PublicToken.PreviousSecrets {
			pubSet[strings.TrimSpace(prev)] = struct{}{}
		}
		adminKeys := make([]string, 0, 1+len(norm.Auth.AdminToken.PreviousSecrets))
		adminKeys = append(adminKeys, norm.Auth.AdminToken.Secret)
		adminKeys = append(adminKeys, norm.Auth.AdminToken.PreviousSecrets...)
		for _, key := range adminKeys {
			if _, shared := pubSet[strings.TrimSpace(key)]; shared {
				return errors.New("production requires distinct auth.publicToken and auth.adminToken signing secrets")
			}
		}
	}
	if needMongo && !hasMongoAuthentication(norm.Mongo) {
		return errors.New("production requires authenticated mongo configuration (mongo.username/password or authenticated mongo.uri)")
	}
	if needRedis {
		if strings.TrimSpace(norm.Redis.Password) == "" {
			return errors.New("production requires redis.password")
		}
		if isKnownDevSecret(norm.Redis.Password) {
			return errors.New("production rejects known development redis.password")
		}
	}
	if needLiveKit {
		if isKnownDevSecret(norm.LiveKit.APIKey) {
			return errors.New("production rejects known development livekit.apiKey")
		}
		if isKnownDevSecret(norm.LiveKit.APISecret) {
			return errors.New("production rejects known development livekit.apiSecret")
		}
		if len(strings.TrimSpace(norm.LiveKit.APISecret)) < minSigningSecretBytes {
			return fmt.Errorf("production requires livekit.apiSecret with at least %d non-whitespace bytes", minSigningSecretBytes)
		}
	}
	return nil
}

func rejectDevTokenSecrets(prefix string, tc TokenConfig) error {
	keys := make([]string, 0, 1+len(tc.PreviousSecrets))
	keys = append(keys, tc.Secret)
	keys = append(keys, tc.PreviousSecrets...)
	for _, k := range keys {
		if isKnownDevSecret(k) {
			return fmt.Errorf("production rejects known development secret in %s", prefix)
		}
	}
	return nil
}

func isKnownDevSecret(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return true
	}
	if strings.HasPrefix(lower, "cohavora-dev-") {
		return true
	}
	switch lower {
	case "cohavora_dev_redis",
		"devkey",
		"secret",
		"apicohavoradevkey",
		"cohavoradevlivekitsecret0123456789":
		return true
	default:
		return false
	}
}

func hasMongoAuthentication(m MongoConfig) bool {
	if strings.TrimSpace(m.Username) != "" && strings.TrimSpace(m.Password) != "" {
		return true
	}
	uri := strings.TrimSpace(m.URI)
	if uri == "" {
		return false
	}
	u, err := url.Parse(uri)
	if err != nil {
		return false
	}
	if u.User != nil && strings.TrimSpace(u.User.Username()) != "" {
		if pw, ok := u.User.Password(); ok && strings.TrimSpace(pw) != "" {
			return true
		}
	}
	if strings.TrimSpace(u.Query().Get("authMechanism")) != "" {
		return true
	}
	return false
}

func parseListenPort(addr string) (int, bool) {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return 0, false
	}
	_, portStr, err := net.SplitHostPort(trimmed)
	if err != nil {
		return 0, false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return 0, false
	}
	return port, true
}

// IsLoopbackListenIP reports whether ip resolves to a loopback interface (e.g., 127.0.0.1, ::1, localhost).
func IsLoopbackListenIP(ip string) bool {
	trimmed := strings.TrimSpace(ip)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	parsed := net.ParseIP(trimmed)
	return parsed != nil && parsed.IsLoopback()
}

func cloneStrings(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cleanNonEmptyStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

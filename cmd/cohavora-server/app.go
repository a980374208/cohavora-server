// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/infra/push"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/repo"
	mongorepo "github.com/a980374208/cohavora-server/internal/repo/mongo"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
	"github.com/a980374208/cohavora-server/internal/repo/store"
	adminsvc "github.com/a980374208/cohavora-server/internal/service/admin"
	agentsvc "github.com/a980374208/cohavora-server/internal/service/agent"
	authsvc "github.com/a980374208/cohavora-server/internal/service/auth"
	callsvc "github.com/a980374208/cohavora-server/internal/service/call"
	contactsvc "github.com/a980374208/cohavora-server/internal/service/contact"
	dmsvc "github.com/a980374208/cohavora-server/internal/service/dm"
	guildsvc "github.com/a980374208/cohavora-server/internal/service/guild"
	meetingsvc "github.com/a980374208/cohavora-server/internal/service/meeting"
	orgsvc "github.com/a980374208/cohavora-server/internal/service/org"
	usersvc "github.com/a980374208/cohavora-server/internal/service/user"
	"github.com/a980374208/cohavora-server/internal/transport/adminhttp"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
	"github.com/a980374208/cohavora-server/internal/transport/publichttp"
	"github.com/a980374208/cohavora-server/internal/transport/server"
	"github.com/a980374208/cohavora-server/internal/transport/ws"
)

const (
	startupProbeTimeout  = 10 * time.Second
	startupProbeInterval = 250 * time.Millisecond
)

func pingWithRetry(ctx context.Context, timeout, interval time.Duration, fn func(context.Context) error) error {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var lastErr error
	for {
		attemptTimeout := 2 * time.Second
		if dl, ok := probeCtx.Deadline(); ok {
			if rem := time.Until(dl); rem > 0 && rem < attemptTimeout {
				attemptTimeout = rem
			}
		}
		attemptCtx, attemptCancel := context.WithTimeout(probeCtx, attemptTimeout)
		lastErr = fn(attemptCtx)
		attemptCancel()
		if lastErr == nil {
			return nil
		}
		select {
		case <-probeCtx.Done():
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("%w (last error: %v)", err, lastErr)
			}
			return lastErr
		case <-time.After(interval):
		}
	}
}

// RuntimeDeps provides optional dependency overrides for BuildRuntimeWithDeps,
// primarily used in full-stack wiring tests without external MongoDB/LiveKit daemons.
type RuntimeDeps struct {
	Users            repo.UserStore
	Meetings         repo.MeetingStore
	Contacts         repo.ContactDB
	Guilds           repo.GuildDB
	DirectMessages   repo.DirectMessageDB
	GuildVoice       repo.GuildVoiceStateStore
	PushTokens       repo.PushTokenDB
	Sessions         repo.SessionStore
	TxRunner         repo.TxRunner
	OrgPages         orgsvc.OrgPageStore
	OrgJournal       orgsvc.OrgJournalStore
	RedisRaw         goredis.UniversalClient
	RTC              livekit.MeetingRTC
	Admission        livekit.RevocableAdmission
	SignalHandler    http.Handler
	PushDispatcher   *push.Dispatcher
	ReadinessCheck   func(context.Context) error
	PatrolInterval   time.Duration
	SkipMongoConnect bool
	SkipRedisConnect bool
	SkipLiveKitInit  bool
}

// BuildRuntime validates cfg, connects infrastructure, runs WAL recovery, wires all
// business services and transport routes, and returns the assembled 4-port server Runtime.
func BuildRuntime(ctx context.Context, cfg *config.Config, mode string, log *zap.Logger, reg *metrics.Registry) (*server.Runtime, error) {
	return BuildRuntimeWithDeps(ctx, cfg, mode, log, reg, RuntimeDeps{})
}

// BuildRuntimeWithDeps is like BuildRuntime but honors non-nil dependency overrides in deps.
func BuildRuntimeWithDeps(
	ctx context.Context,
	cfg *config.Config,
	mode string,
	log *zap.Logger,
	reg *metrics.Registry,
	deps RuntimeDeps,
) (*server.Runtime, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg == nil {
		return nil, fmt.Errorf("app: config is required")
	}
	norm := cfg.Normalized()
	if err := norm.Validate(mode); err != nil {
		return nil, fmt.Errorf("app: invalid configuration: %w", err)
	}
	if log == nil {
		log = zap.NewNop()
	}
	if reg == nil {
		reg = metrics.NewRegistry()
	}

	var (
		mongoClient *mongorepo.Client
		mongoReady  bool
		redisClient *redisrepo.Client
		redisRaw    = deps.RedisRaw
	)

	cleanupInfra := func() {
		if redisClient != nil {
			if err := redisClient.Close(); err != nil {
				log.Warn("failed to close redis client", zap.Error(err))
			}
		}
		if mongoClient != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := mongoClient.Close(closeCtx); err != nil {
				log.Warn("failed to close mongo client", zap.Error(err))
			}
		}
	}

	if !deps.SkipMongoConnect {
		if strings.TrimSpace(norm.Mongo.URI) == "" && len(norm.Mongo.Address) == 0 {
			cleanupInfra()
			return nil, fmt.Errorf("app: mongo configuration is required")
		}
		mc, err := mongorepo.NewClient(ctx, norm.Mongo)
		if err != nil {
			cleanupInfra()
			return nil, fmt.Errorf("app: init mongo client: %w", err)
		}
		mongoClient = mc
		if err := pingWithRetry(ctx, startupProbeTimeout, startupProbeInterval, mongoClient.Ping); err != nil {
			cleanupInfra()
			return nil, fmt.Errorf("app: mongo connectivity check failed: %w", err)
		}
		mongoReady = true
		log.Info("mongo connectivity verified", zap.String("database", norm.Mongo.Database))
	}

	if redisRaw == nil && !deps.SkipRedisConnect {
		if len(norm.Redis.Address) == 0 {
			cleanupInfra()
			return nil, fmt.Errorf("app: redis address is required")
		}
		rc, err := redisrepo.NewClient(ctx, norm.Redis)
		if err != nil {
			cleanupInfra()
			return nil, fmt.Errorf("app: init redis client: %w", err)
		}
		redisClient = rc
		redisRaw = rc.Raw()
		if err := pingWithRetry(ctx, startupProbeTimeout, startupProbeInterval, redisClient.Ping); err != nil {
			cleanupInfra()
			return nil, fmt.Errorf("app: redis connectivity check failed: %w", err)
		}
		log.Info("redis connectivity verified", zap.Bool("clusterMode", norm.Redis.ClusterMode))
	}

	var (
		userCache    *redisrepo.UserCache
		meetingCache *redisrepo.MeetingCache
		sessionCache repo.SessionCache
	)
	if redisRaw != nil {
		userCache = redisrepo.NewUserCache(redisRaw)
		meetingCache = redisrepo.NewMeetingCache(redisRaw)
		sessionCache = redisrepo.NewSessionCache(redisRaw, norm.Auth.PublicToken.Secret, norm.Auth.PublicToken.PreviousSecrets)
	}

	userStore := deps.Users
	meetingStore := deps.Meetings
	contactDB := deps.Contacts
	guildDB := deps.Guilds
	dmDB := deps.DirectMessages
	guildVoiceStore := deps.GuildVoice
	pushTokenDB := deps.PushTokens
	sessionStore := deps.Sessions
	txRunner := deps.TxRunner
	orgPageStore := deps.OrgPages
	orgJournalStore := deps.OrgJournal

	if mongoReady && mongoClient != nil {
		if err := mongorepo.RequireTransactions(ctx, mongoClient); err != nil {
			cleanupInfra()
			return nil, fmt.Errorf("app: mongodb replica set required for organization consistency (for single-node deployment run rs.initiate()): %w", err)
		}
		db := mongoClient.Database()
		if txRunner == nil {
			txRunner = mongorepo.NewTxRunner(mongoClient)
		}
		if userStore == nil {
			userDB, err := mongorepo.NewUserDB(db)
			if err != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: init user repository: %w", err)
			}
			userStore = store.NewUserStore(userDB, userCache, nil, txRunner)
		}
		if meetingStore == nil {
			meetingDB, err := mongorepo.NewMeetingDB(db)
			if err != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: init meeting repository: %w", err)
			}
			meetingStore = store.NewMeetingStore(meetingDB, meetingCache, nil, txRunner)
		}
		if contactDB == nil {
			cdb, err := mongorepo.NewContactDB(db)
			if err != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: init contact repository: %w", err)
			}
			contactDB = cdb
		}
		if guildDB == nil {
			gdb, err := mongorepo.NewGuildDBWithTx(db, txRunner)
			if err != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: init guild repository: %w", err)
			}
			guildDB = gdb
		}
		if dmDB == nil {
			ddb, err := mongorepo.NewDirectMessageDBWithTx(db, txRunner)
			if err != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: init direct message repository: %w", err)
			}
			dmDB = ddb
		}
		if pushTokenDB == nil {
			pdb, err := mongorepo.NewPushTokenDB(db)
			if err != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: init push token repository: %w", err)
			}
			pushTokenDB = pdb
		}
		if sessionStore == nil {
			sdb, err := mongorepo.NewSessionDB(db)
			if err != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: init session repository: %w", err)
			}
			sessionStore = store.NewSessionStore(sdb, sessionCache)
		}
		if orgJournalStore == nil {
			orgJournalStore = &orgJournalAdapter{db: mongorepo.NewOrgJournalDB(db)}
		}
		if orgPageStore == nil {
			orgPageStore = &orgPageStoreAdapter{reader: mongorepo.NewOrgPageReader(db)}
		}
	}

	var eventHub *events.Hub
	if redisRaw != nil {
		eventHub = events.NewHub(redisRaw)
	}
	if guildDB == nil {
		guildDB = store.NewMemoryGuildDB()
	}
	if dmDB == nil {
		dmDB = store.NewMemoryDirectMessageDB()
	}
	if guildVoiceStore == nil {
		guildVoiceStore = redisrepo.NewGuildVoiceStore(redisRaw)
	}

	pushDispatcher := deps.PushDispatcher
	if pushDispatcher == nil {
		var pushTokenStore push.TokenStore
		if pushTokenDB != nil {
			pushTokenStore = &pushTokenStoreAdapter{db: pushTokenDB}
		}
		pd, err := push.NewDispatcher(norm.Push, pushTokenStore, log)
		if err != nil {
			log.Warn("push dispatcher initialization failed; degrading push wakeups to disabled", zap.Error(err))
			disabledPush := norm.Push
			disabledPush.Enable = false
			pd, _ = push.NewDispatcher(disabledPush, pushTokenStore, log)
		}
		pushDispatcher = pd
	}

	rtcClient := deps.RTC
	admissionClient := deps.Admission
	signalHandler := deps.SignalHandler
	needSignalProxy := !deps.SkipLiveKitInit && mode != server.ModeAdmin && strings.TrimSpace(norm.LiveKit.SignalListen) != ""
	if !deps.SkipLiveKitInit && strings.TrimSpace(norm.LiveKit.APIKey) != "" && strings.TrimSpace(norm.LiveKit.APISecret) != "" {
		if (rtcClient == nil || signalHandler == nil) && redisRaw != nil && strings.TrimSpace(norm.LiveKit.InnerURL) != "" {
			prot, err := livekit.NewProtected(norm.LiveKit, redisRaw, log)
			if err != nil {
				if needSignalProxy && signalHandler == nil {
					cleanupInfra()
					return nil, fmt.Errorf("app: init protected livekit signal admission: %w", err)
				}
				if rtcClient == nil {
					log.Warn("protected livekit admission initialization failed; falling back to plain client", zap.Error(err))
					plain := livekit.NewClient(norm.LiveKit, log)
					rtcClient = plain
					if admissionClient == nil {
						admissionClient = plain
					}
				}
			} else {
				if rtcClient == nil {
					rtcClient = prot
				}
				if admissionClient == nil {
					admissionClient = prot
				}
				if signalHandler == nil {
					signalHandler = prot
				}
			}
		} else if rtcClient == nil {
			plain := livekit.NewClient(norm.LiveKit, log)
			rtcClient = plain
			if admissionClient == nil {
				admissionClient = plain
			}
		}
	}
	if needSignalProxy && signalHandler == nil {
		cleanupInfra()
		return nil, fmt.Errorf("app: livekit signal proxy requires redis and livekit.innerUrl when livekit.signalListen is enabled")
	}

	publicJWT := jwt.NewManager(jwt.Options{
		Secret:          norm.Auth.PublicToken.Secret,
		PreviousSecrets: norm.Auth.PublicToken.PreviousSecrets,
		Expires:         time.Duration(norm.Auth.PublicToken.AccessExpireSeconds) * time.Second,
	})
	adminTokenTTL := time.Duration(norm.Auth.AdminToken.Expire) * 24 * time.Hour
	if adminTokenTTL <= 0 {
		adminTokenTTL = 24 * time.Hour
	}
	adminJWT := jwt.NewManager(jwt.Options{
		Secret:          norm.Auth.AdminToken.Secret,
		PreviousSecrets: norm.Auth.AdminToken.PreviousSecrets,
		Expires:         adminTokenTTL,
	})

	meetingRef := &deferredMeetingCreator{}

	var contactSvc contactsvc.Service
	if contactDB != nil {
		svc, err := contactsvc.New(contactsvc.Dependencies{
			Users:    userStore,
			Contacts: contactDB,
			TxRunner: txRunner,
			EventHub: eventHub,
			Logger:   log,
		})
		if err != nil {
			cleanupInfra()
			return nil, fmt.Errorf("app: init contact service: %w", err)
		}
		contactSvc = svc
	}

	var callSvc *callsvc.Service
	if meetingStore != nil || userStore != nil || redisRaw != nil {
		var blockedChecker callsvc.ContactBlockedChecker
		if contactSvc != nil {
			blockedChecker = contactSvc
		}
		callSvc = callsvc.NewService(callsvc.Options{
			Meetings:       meetingStore,
			Users:          userStore,
			Contacts:       blockedChecker,
			MeetingCreator: meetingRef,
			RTC:            rtcClient,
			Admission:      admissionClient,
			Redis:          redisRaw,
			EventHub:       eventHub,
			PushTokens:     pushTokenDB,
			PushDispatcher: pushDispatcher,
			Logger:         log,
		})
	}

	var agentRTC agentsvc.AgentRTC
	if rtcClient != nil {
		agentRTC = &agentRTCAdapter{rtc: rtcClient}
	}
	var agentSvc *agentsvc.Service
	if agentRTC != nil || meetingStore != nil {
		agentSvc = agentsvc.NewService(meetingStore, userStore, agentRTC, redisRaw, log)
	}
	var agentRevoker meetingsvc.UserAgentRevoker
	if agentSvc != nil {
		agentRevoker = agentSvc
	}

	var inviteCoord meetingsvc.InviteCoordinator
	if callSvc != nil {
		inviteCoord = callSvc
	}
	meetingSvc := meetingsvc.NewService(meetingsvc.Options{
		Meetings:           meetingStore,
		Users:              userStore,
		RTC:                rtcClient,
		Admission:          admissionClient,
		Redis:              redisRaw,
		EventHub:           eventHub,
		Invites:            inviteCoord,
		AgentRevoker:       agentRevoker,
		TargetSessionIDsFn: authsvc.TargetSessionIDsFromContext,
		TargetDeviceIDsFn:  authsvc.TargetDeviceIDsFromContext,
		Metrics:            reg,
		Logger:             log,
		PatrolInterval:     deps.PatrolInterval,
	})
	meetingRef.set(meetingSvc)

	var authSvc authsvc.Service
	if userStore != nil {
		var cleaner authsvc.MeetingCleaner
		if meetingSvc != nil {
			cleaner = meetingSvc
		}
		svc, err := authsvc.New(authsvc.Dependencies{
			Users:          userStore,
			Sessions:       sessionStore,
			JWT:            publicJWT,
			EventHub:       eventHub,
			MeetingCleaner: cleaner,
			TokenConfig:    norm.Auth.PublicToken,
			Logger:         log,
		})
		if err != nil {
			if callSvc != nil {
				callSvc.Close()
			}
			cleanupInfra()
			return nil, fmt.Errorf("app: init auth service: %w", err)
		}
		authSvc = svc
	}

	var userSvc *usersvc.Service
	if userStore != nil {
		var profileProjector usersvc.PublicProfileProjector
		if contactSvc != nil {
			profileProjector = contactSvc
		}
		userSvc = usersvc.NewService(usersvc.Options{
			Users:           userStore,
			PasswordUpdater: authSvc,
			Projector:       profileProjector,
			Metrics:         reg,
			Logger:          log,
		})
	}

	var orgSvc orgsvc.Service
	if contactDB != nil {
		svc, err := orgsvc.New(orgsvc.Dependencies{
			Users:          userStore,
			Contacts:       contactDB,
			Redis:          redisRaw,
			EventHub:       eventHub,
			TxRunner:       txRunner,
			SessionRevoker: authSvc,
			PageStore:      orgPageStore,
			Journal:        orgJournalStore,
			Logger:         log,
		})
		if err != nil {
			cleanupInfra()
			return nil, fmt.Errorf("app: init org service: %w", err)
		}
		orgSvc = svc
		// Recover any interrupted standalone WAL org write before serving requests.
		recovered, version, recErr := orgSvc.ResumeOrgWrite(ctx)
		if recErr != nil {
			// A busy writer without a pending plan need not block startup.
			// Never expose a partial snapshot when replay is still required.
			if pending, checkErr := orgJournalStore.Pending(ctx); checkErr != nil || pending != nil {
				cleanupInfra()
				return nil, fmt.Errorf("app: recover pending organization write: %w", recErr)
			}
			log.Warn("startup org WAL recovery returned error", zap.Error(recErr))
		} else if recovered {
			log.Info("recovered pending org WAL write at startup", zap.Int64("treeVersion", version))
		}
	}

	adminSvc := adminsvc.NewService(adminsvc.Options{
		Users:         userStore,
		Contacts:      contactDB,
		OrgWrite:      orgSvc,
		TxRunner:      txRunner,
		Auth:          authSvc,
		Redis:         redisRaw,
		AdminJWT:      adminJWT,
		AdminTokenTTL: adminTokenTTL,
		OrgFounders:   norm.Server.Admin.OrgFounders,
		EventHub:      eventHub,
		Metrics:       reg,
		Logger:        log,
	})

	guildSvc := guildsvc.NewService(guildsvc.Options{
		Guilds:     guildDB,
		Users:      userStore,
		VoiceStore: guildVoiceStore,
		RTC:        rtcClient,
		Redis:      redisRaw,
		EventHub:   eventHub,
		Logger:     log,
	})
	if meetingSvc != nil {
		meetingSvc.SetGuildVoiceEvictor(guildSvc.EvictUserActiveVoice)
	}
	if callSvc != nil {
		callSvc.SetGuildVoiceEvictor(guildSvc.EvictUserActiveVoice)
	}
	dmSvc := dmsvc.NewService(dmsvc.Options{
		DMs:      dmDB,
		Users:    userStore,
		Contacts: contactDB,
		Guilds:   guildDB,
		EventHub: eventHub,
		Logger:   log,
	})

	var wsGateway *ws.Gateway
	var wsHandler publichttp.WSGatewayHandler
	if mode != server.ModeAdmin && (redisRaw != nil || authSvc != nil) {
		var callFinder ws.ActiveCallFinder
		if callSvc != nil {
			callFinder = callSvc
		}
		var presenceAuth ws.PresenceAuthorizer
		if contactSvc != nil {
			presenceAuth = contactSvc
		}
		wsGateway = ws.NewGateway(ws.Options{
			Redis:              redisRaw,
			EventHub:           eventHub,
			CallFinder:         callFinder,
			PresenceAuthorizer: presenceAuth,
			GuildMemberships:   guildSvc,
			Sessions:           authSvc,
			TokenConfig:        norm.Auth.PublicToken,
			Metrics:            reg,
			Logger:             log,
		})
		wsHandler = wsGateway
	}

	authMW := mw.NewAuthMiddleware(mw.AuthOptions{
		JWT:         publicJWT,
		Redis:       redisRaw,
		Validator:   authSvc,
		TokenConfig: norm.Auth.PublicToken,
		Logger:      log,
	})

	loginLimiter := mw.NewRedisIPRateLimiter(redisRaw, "login", 120, time.Minute)
	loginAccountLimiter := mw.NewDualBucketLimiter(redisRaw, "login_account", 20, 0, time.Minute)
	refreshLimiter := mw.NewDualBucketLimiter(redisRaw, "refresh", 10, 600, time.Minute)
	passwordLimiter := mw.NewDualBucketLimiter(redisRaw, "password_update", 10, 60, time.Minute)
	meetingJoinLimiter := mw.NewDualBucketLimiter(redisRaw, "meeting_join", 30, 300, time.Minute)
	meetingTokenLimiter := mw.NewDualBucketLimiter(redisRaw, "meeting_token", 60, 600, time.Minute)
	adminAuthLimiter := mw.NewRedisIPRateLimiter(redisRaw, "admin_auth", 20, time.Minute)

	var (
		userAccountSvc publichttp.UserAccountService
		contactHandler publichttp.ContactService
		callHandler    publichttp.CallService
		webhookHandler publichttp.WebhookService
		meetingHandler publichttp.MeetingService
		agentHandler   publichttp.AgentService
	)
	if userSvc != nil {
		userAccountSvc = &userAccountAdapter{svc: userSvc}
	}
	if contactSvc != nil {
		contactHandler = contactSvc
	}
	var callWebhook publichttp.WebhookService
	if callSvc != nil {
		callHandler = callSvc
		callWebhook = callSvc
	}
	webhookHandler = publichttp.NewCompositeWebhookService(callWebhook, guildSvc)
	if meetingSvc != nil {
		meetingHandler = &meetingServiceAdapter{Service: meetingSvc}
	}
	if agentSvc != nil {
		agentHandler = agentSvc
	}

	publicRegister := func(engine *gin.Engine) {
		publichttp.RegisterRoutes(engine, publichttp.RouterDeps{
			Auth:                 authMW,
			AuthService:          authSvc,
			UserService:          userAccountSvc,
			ContactService:       contactHandler,
			CallService:          callHandler,
			MeetingService:       meetingHandler,
			AgentService:         agentHandler,
			GuildService:         guildSvc,
			DirectMessageService: dmSvc,
			WebhookService:       webhookHandler,
			WSGateway:            wsHandler,
			Redis:               redisRaw,
			LoginLimiter:        loginLimiter,
			LoginAccountLimiter: loginAccountLimiter,
			RefreshLimiter:      refreshLimiter,
			PasswordLimiter:     passwordLimiter,
			MeetingJoinLimiter:  meetingJoinLimiter,
			MeetingTokenLimiter: meetingTokenLimiter,
			I18nDir:             norm.Server.Public.I18nDir,
			LiveKitAPIKey:       norm.LiveKit.APIKey,
			LiveKitAPISecret: norm.LiveKit.APISecret,
			Logger:           log,
		})
	}

	var (
		adminHandlerSvc adminhttp.AdminService
		founderVerifier adminhttp.FounderVerifier
		userImporter    adminhttp.UserImporter
		userRegistrar   adminhttp.UserRegistrar
		adminOrgHandler adminhttp.OrgService
	)
	if adminSvc != nil {
		ad := &adminServiceAdapter{svc: adminSvc}
		adminHandlerSvc = ad
		founderVerifier = ad
		userImporter = ad
	}
	if userSvc != nil {
		userRegistrar = userSvc
	}
	if orgSvc != nil {
		adminOrgHandler = &adminOrgAdapter{svc: orgSvc}
	}

	adminRegister := func(engine *gin.Engine) {
		adminhttp.RegisterRoutes(engine, adminhttp.RouterDeps{
			Admin:                 adminHandlerSvc,
			Verifier:              founderVerifier,
			Registrar:             userRegistrar,
			Importer:              userImporter,
			Org:                   adminOrgHandler,
			Redis:                 redisRaw,
			AuthLimiter:           adminAuthLimiter,
			DisablePublicRegister: !norm.Server.Admin.IsPublicRegisterAllowed(),
		})
	}

	readinessCheck := deps.ReadinessCheck
	if readinessCheck == nil {
		readinessCheck = func(checkCtx context.Context) error {
			if !deps.SkipMongoConnect {
				if mongoClient == nil {
					return fmt.Errorf("mongo client unavailable")
				}
				if err := mongoClient.Ping(checkCtx); err != nil {
					return fmt.Errorf("mongo ping: %w", err)
				}
			}
			if !deps.SkipRedisConnect {
				if redisClient != nil {
					if err := redisClient.Ping(checkCtx); err != nil {
						return fmt.Errorf("redis ping: %w", err)
					}
				} else if redisRaw != nil {
					if err := redisRaw.Ping(checkCtx).Err(); err != nil {
						return fmt.Errorf("redis ping: %w", err)
					}
				} else {
					return fmt.Errorf("redis client unavailable")
				}
			}
			if mode != server.ModeAdmin && authSvc == nil {
				return fmt.Errorf("auth service unavailable")
			}
			if needSignalProxy && signalHandler == nil {
				return fmt.Errorf("livekit signal admission unavailable")
			}
			return nil
		}
	}

	var workers []server.WorkerFunc
	if mode != server.ModeAdmin && meetingSvc != nil {
		workers = append(workers, meetingSvc.RunStatusPatrol)
	}
	if mode != server.ModeAdmin && eventHub != nil && dmSvc != nil {
		workers = append(workers, dmSvc.RunPendingDeliveries)
	}
	if mode != server.ModeAdmin && guildSvc != nil {
		voicePatrolInterval := deps.PatrolInterval
		workers = append(workers, func(bgCtx context.Context) {
			guildSvc.RunVoicePatrol(bgCtx, voicePatrolInterval)
		})
	}

	var onWSClose func()
	if wsGateway != nil {
		onWSClose = wsGateway.Close
	}

	cleanup := func() {
		if callSvc != nil {
			callSvc.Close()
		}
		cleanupInfra()
	}

	return server.New(server.Options{
		Config:            norm,
		Mode:              mode,
		Logger:            log,
		Metrics:           reg,
		ReadinessCheck:    readinessCheck,
		PublicRegister:    publicRegister,
		AdminRegister:     adminRegister,
		SignalHandler:     signalHandler,
		BackgroundWorkers: workers,
		OnWSClose:         onWSClose,
		Cleanup:           cleanup,
	})
}

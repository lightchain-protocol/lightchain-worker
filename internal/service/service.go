// Package service wires all worker sidecar components together and manages the
// startup + graceful shutdown lifecycle.
package service

import (
	"context"
	"crypto/ecdh"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	ethkeystore "github.com/ethereum/go-ethereum/accounts/keystore"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"

	pkgcrypto "github.com/lightchain/pkg/crypto"
	pkgtypes "github.com/lightchain/pkg/types"

	"github.com/lightchain/worker/internal/blob"
	"github.com/lightchain/worker/internal/chain"
	"github.com/lightchain/worker/internal/config"
	gw "github.com/lightchain/worker/internal/gateway"
	"github.com/lightchain/worker/internal/healthstate"
	"github.com/lightchain/worker/internal/heartbeat"
	"github.com/lightchain/worker/internal/hwinfo"
	"github.com/lightchain/worker/internal/keystore"
	"github.com/lightchain/worker/internal/metrics"
	"github.com/lightchain/worker/internal/ollama"
	"github.com/lightchain/worker/internal/pipeline"
	"github.com/lightchain/worker/internal/registration"
	"github.com/lightchain/worker/internal/release"
	"github.com/lightchain/worker/internal/runtimepin"
	"github.com/lightchain/worker/internal/search"
	"github.com/lightchain/worker/internal/sortition"
	"github.com/lightchain/worker/internal/voice"
)

// startupHeartbeatTimeout is the maximum time allowed for the initial heartbeat
// write during service startup. It validates Redis connectivity before accepting traffic.
const startupHeartbeatTimeout = 5 * time.Second

// shutdownDrainTimeout is the maximum time allowed for the SIGTERM-driven
// drain marker write. Set short — the goal is best-effort signalling, not
// blocking the shutdown sequence on a network round trip.
const shutdownDrainTimeout = 10 * time.Second

// jobCancelGrace is how long a sortition-mode shutdown waits for the jobs it
// cancelled at SHUTDOWN_TIMEOUT to return, before it zeroes the session keys
// and closes the clients they use. It covers a cancelled job publishing its
// error frame (5 s at most).
const jobCancelGrace = 10 * time.Second

// drainTTLLookupTimeout bounds the on-chain dispute-window RPC so a hung
// lookup cannot consume the budget reserved for the Redis write that
// follows. Falling back to drainTTLFallback in this window leaves time
// for SetDraining to succeed.
const drainTTLLookupTimeout = 4 * time.Second

// drainTTLFallback is used when the on-chain dispute window cannot be read
// at drain time (RPC down, context cancelled, etc.). 24h matches the live
// testnet dispute window, with a small implicit slack via the shutdown
// timeout. See docs/worker-drain-plan.md.
const drainTTLFallback = 24 * time.Hour

// defaultDrainSlack is the fallback added to the on-chain dispute window
// when computing the drain TTL if cfg.DrainSlack is zero. It gives the
// operator time to run claimTimeout/releaseJobs/deregister/withdraw after
// the dispute window passes without the drain marker silently expiring
// mid-cleanup. Override via LIGHTCHAIN_DRAIN_SLACK.
const defaultDrainSlack = 2 * time.Hour

// Service owns all worker sidecar components and coordinates startup and shutdown.
type Service struct {
	cfg             *config.Config
	workerAddr      common.Address
	chainClient     *chain.ChainClient
	coordinator     *chain.SubpoolCoordinator
	redis           *redis.Client
	monitor         *heartbeat.Monitor
	asynqServer     *asynq.Server
	asynqMux        *asynq.ServeMux
	sessionKeyStore *keystore.SessionKeyStore
	jobCounter      *atomic.Int32
	logger          *slog.Logger

	// metrics owns the Prometheus registry; metricsServer is the HTTP server
	// exposing /metrics. Server is non-nil iff cfg.MetricsListenAddr != "".
	metrics       *metrics.Metrics
	metricsServer *http.Server

	// Gateway mode (non-nil when WORKER_GATEWAY_URL is set). streamPub is
	// non-nil only in the external sortition profile.
	gwClient  *gw.Client
	gwHandler *pipeline.JobHandler
	streamPub *gw.StreamPublisher

	// Hex model IDs and capability tokens the gateway heartbeat advertises.
	// The Redis monitor carries its own copy.
	advertisedModels []string
	advertisedCaps   []string
	// gpuProber reads the GPU report both heartbeats carry.
	gpuProber *hwinfo.Prober
	// runtimeProber reads the engine version and model digests both heartbeats
	// carry; health is the service record that outlives the process.
	runtimeProber *runtimepin.Prober
	health        *healthstate.Tracker

	// Release subsystem. Store is always non-nil (the Tracker writes to it
	// from the pipeline regardless of cfg.ReleaseEnabled). Scheduler and
	// Reconciler are nil when ReleaseEnabled=false; in that case the
	// operator is expected to settle via worker-cli release.
	releaseStore      release.Store
	releaseTracker    *release.Tracker
	releaseScheduler  *release.Scheduler
	releaseReconciler *release.Reconciler

	// Sortition mode (non-nil when SortitionEnabled). Takes precedence over
	// gateway and direct modes when set.
	sessionWatcher *sortition.SessionWatcher
	jobWatcher     *sortition.JobWatcher
}

// ecdhKeyChecker adapts the worker ECDH private key to the sortition.KeyChecker
// interface so the JobWatcher can skip jobs whose session key was wrapped for a
// different worker before wasting GPU time on a decrypt-bound failure.
type ecdhKeyChecker struct {
	key *ecdh.PrivateKey
}

func (c ecdhKeyChecker) CanDecryptSessionKey(enc []byte) bool {
	_, err := pkgcrypto.DecryptSessionKey(enc, c.key)
	return err == nil
}

// releaseMetricsAdapter bridges release.Metrics (a tiny consumer-side
// interface) to the worker's Prometheus collectors. Service constructs
// one instance and passes it to both the Scheduler and the Reconciler.
type releaseMetricsAdapter struct{ m *metrics.Metrics }

func (a releaseMetricsAdapter) SetPending(n int)  { a.m.ReleasePending.Set(float64(n)) }
func (a releaseMetricsAdapter) IncReleased(n int) { a.m.ReleaseReleasedTotal.Add(float64(n)) }
func (a releaseMetricsAdapter) IncFailed(n int)   { a.m.ReleaseFailedTotal.Add(float64(n)) }
func (a releaseMetricsAdapter) IncDropped(reason string) {
	a.m.ReleaseDroppedTotal.WithLabelValues(reason).Inc()
}
func (a releaseMetricsAdapter) IncPauseEvent() { a.m.ReleasePauseEventsTotal.Inc() }
func (a releaseMetricsAdapter) SetLastSuccessTimestamp(ts int64) {
	a.m.ReleaseLastSuccessTimestamp.Set(float64(ts))
}

func (a releaseMetricsAdapter) SetReconcileLastBlock(block uint64) {
	a.m.ReleaseReconcileLastBlock.Set(float64(block))
}

// buildReleaseConfig translates the flat env-var fields on config.Config
// into the release package's typed Config. Lives in the service package so
// the release package never has to import config (which would cycle).
func buildReleaseConfig(cfg *config.Config) release.Config {
	return release.Config{
		Enabled:               cfg.ReleaseEnabled,
		StatePath:             cfg.ReleaseStatePath,
		Interval:              cfg.ReleaseInterval,
		ProbeInterval:         cfg.ReleaseProbeInterval,
		BatchThreshold:        cfg.ReleaseBatchThreshold,
		MaxBatchSize:          cfg.ReleaseMaxBatchSize,
		TxTimeout:             cfg.ReleaseTxTimeout,
		StartBlock:            cfg.ReleaseStartBlock,
		ChunkSize:             cfg.ReleaseChunkSize,
		Confirmations:         cfg.ReleaseConfirmations,
		ReconcileInterval:     cfg.ReleaseReconcileInterval,
		BackoffBase:           cfg.ReleaseBackoffBase,
		BackoffMax:            cfg.ReleaseBackoffMax,
		PausedCycleBackoff:    cfg.ReleasePausedCycleBackoff,
		StaleDisputeWarnAfter: cfg.ReleaseStaleDisputeWarnAfter,
		DisputeWindowOverride: cfg.ReleaseDisputeWindowOverride,
		DisputeWindowCacheTTL: cfg.ReleaseDisputeWindowCacheTTL,
	}
}

// New initializes all components: loads keys, dials chain + Redis, registers on-chain,
// creates the job pipeline, and returns a fully ready Service. Call Run to start.
func New(cfg *config.Config) (*Service, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config must not be nil")
	}

	logger := newLogger(cfg.LogLevel, cfg.LogFormat)

	if cfg.SortitionEnabled && cfg.WorkerGatewayURL != "" {
		logger.Info("external worker profile: sortition assignment with gateway egress (responses, heartbeat, drain via worker-gateway)")
	}

	// Load Ethereum signing key from the go-ethereum keystore file
	keystoreJSON, err := os.ReadFile(cfg.WorkerKeystorePath)
	if err != nil {
		return nil, fmt.Errorf("read keystore %s: %w", cfg.WorkerKeystorePath, err)
	}

	ethKey, err := ethkeystore.DecryptKey(keystoreJSON, cfg.WorkerKeystorePassword)
	if err != nil {
		return nil, fmt.Errorf("decrypt Ethereum keystore: %w", err)
	}

	signingKey := ethKey.PrivateKey
	workerAddr := crypto.PubkeyToAddress(signingKey.PublicKey)

	// Load or generate the ECDH encryption key pair
	ecdhKey, err := keystore.LoadOrGenerate(cfg.EncryptionKeystorePath, cfg.WorkerKeystorePassword)
	if err != nil {
		return nil, fmt.Errorf("load ECDH keystore: %w", err)
	}

	// Parse model IDs from config strings
	modelIDs := make([][32]byte, 0, len(cfg.SupportedModels))
	for _, s := range cfg.SupportedModels {
		id, err := config.ParseModelID(s)
		if err != nil {
			return nil, fmt.Errorf("parse model ID %q: %w", s, err)
		}
		modelIDs = append(modelIDs, id)
	}

	// Reject duplicate model IDs before any on-chain I/O
	seen := make(map[[32]byte]bool, len(modelIDs))
	for _, id := range modelIDs {
		if seen[id] {
			return nil, fmt.Errorf("duplicate model ID in SUPPORTED_MODELS: %s", modelIDToHex(id))
		}
		seen[id] = true
	}

	// Build hex model ID strings for heartbeat payload
	modelHexStrings := make([]string, len(modelIDs))
	modelIDToName := make(map[string]string, len(modelIDs)*2)
	for i, id := range modelIDs {
		modelHex := modelIDToHex(id)
		modelHexStrings[i] = modelHex
		modelIDToName[strings.ToLower(modelHex)] = cfg.SupportedModels[i]
		modelIDToName[strings.TrimPrefix(strings.ToLower(modelHex), "0x")] = cfg.SupportedModels[i]
	}

	// Per-signing-key subpool coordinator. ONE instance is shared across
	// every tx submission path (BlobTxSubmitter and ChainClient). It
	// serializes ACROSS tx classes (blob vs legacy) — which geth requires
	// at the sender-reservation boundary — while allowing unbounded
	// within-class concurrency. See internal/chain/subpool_coordinator.go.
	coordinator := chain.NewSubpoolCoordinator(logger, 0)

	// Per-signing-key stuck-nonce tracker. Shared across submitters so
	// "address already reserved" hits from ACK/CompleteJob broadcasts
	// accumulate into the blob path's replacement decision.
	stuckTracker := chain.NewStuckNonceTracker()

	// Dial chain (now includes JobRegistry binding)
	chainClient, err := chain.NewChainClient(
		cfg.RPCURL,
		cfg.ChainID,
		cfg.WorkerRegistryAddress,
		cfg.AIConfigAddress,
		cfg.JobRegistryAddress,
		cfg.SessionManagerAddress,
		signingKey,
		cfg.GasPriceMultiplierBps,
		coordinator,
		stuckTracker,
	)
	if err != nil {
		coordinator.Close()
		return nil, fmt.Errorf("connect to chain: %w", err)
	}

	// Validate on-chain registration (read-only — registration is handled by the operator CLI)
	validator := registration.NewValidator(chainClient, workerAddr, logger)

	valCtx, valCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer valCancel()

	ecdhPubKeyBytes := ecdhKey.PublicKey().Bytes()
	if err := validator.Validate(valCtx, ecdhPubKeyBytes); err != nil {
		chainClient.Close()
		return nil, fmt.Errorf("validate registration: %w", err)
	}

	// Session key store
	sessionKeyStore, err := keystore.NewSessionKeyStore(cfg.SessionKeyFile, cfg.WorkerKeystorePassword)
	if err != nil {
		chainClient.Close()
		return nil, fmt.Errorf("create session key store: %w", err)
	}

	// Ollama client. keep_alive and the options object ride in every
	// request body, so they configure any Ollama instance the worker talks
	// to without operator action on that host.
	ollamaClient := ollama.NewOllamaClientWithOptions(cfg.OllamaURL, cfg.OllamaTimeout, ollama.ClientOptions{
		KeepAlive:  cfg.OllamaKeepAlive,
		NumPredict: cfg.OllamaNumPredict,
		NumCtx:     cfg.OllamaNumCtx,
		Think:      ollama.ThinkSetting(cfg.OllamaThink),
	})
	if err := ollamaClient.VerifyModels(context.Background(), cfg.SupportedModels); err != nil {
		logger.Warn("ollama model verification failed (non-fatal)", "error", err)
	}
	if err := checkRuntimePins(context.Background(), cfg, logger); err != nil {
		chainClient.Close()
		return nil, err
	}
	runtimeProber := runtimepin.NewProber(cfg.OllamaURL, cfg.RuntimePins, cfg.SupportedModels, time.Minute)
	health, healthErr := healthstate.Open(cfg.HealthStateDir, cfg.HealthRestartGrace, time.Now())
	if healthErr != nil {
		logger.Warn("health state not kept across restarts (non-fatal)", "error", healthErr)
	}
	hs := health.Snapshot()
	logger.Info("service period", "since", time.Unix(hs.ServiceSince, 0).UTC().Format(time.RFC3339), "restarts", hs.Restarts)
	if cfg.OllamaReasoningNumPredict > 0 {
		thinking, err := ollamaClient.ThinkingModels(context.Background(), cfg.SupportedModels)
		if err != nil {
			logger.Warn("ollama reasoning-model detection incomplete (non-fatal)", "error", err)
		}
		cfg.ModelOptions = ollama.WithReasoningAllowance(cfg.ModelOptions, thinking, cfg.OllamaNumPredict, cfg.OllamaReasoningNumPredict)
		logger.Info("reasoning models detected", "models", thinking, "numPredict", cfg.OllamaReasoningNumPredict)
	}

	// Blob fetcher + submitter (mode-dependent)
	blobMode := strings.ToLower(strings.TrimSpace(os.Getenv("BLOB_MODE")))
	var blobFetcher blob.BlobFetcher
	var blobSubmitter blob.BlobSubmitter
	var redisClient *redis.Client
	var redisOpts *redis.Options

	switch blobMode {
	case "redis":
		// Redis blob mode requires a Redis connection for blob I/O.
		redisOpts, err = redisOptions(cfg)
		if err != nil {
			chainClient.Close()
			return nil, err
		}
		redisClient = redis.NewClient(redisOpts)
		blobFetcher = blob.NewRedisBlobFetcher(redisClient)
		blobSubmitter = blob.NewRedisBlobSubmitter(redisClient)
		logger.Info("blob mode: redis (dev)")
	case "", "beacon":
		blobFetcher = blob.NewBeaconClient(
			cfg.BeaconAPIURL,
			chainClient.EthClient(),
			cfg.BlobFetchTimeout,
			cfg.BlobFetchRetries,
		)
		blobSubmitter = blob.NewBlobTxSubmitter(
			chainClient.EthClient(),
			signingKey,
			big.NewInt(cfg.ChainID),
			chainClient.NonceManager(),
			cfg.MaxGasPrice,
			coordinator,
			stuckTracker,
			blob.StuckNonceConfig{
				Threshold:   cfg.StuckNonceThreshold,
				MaxBumps:    cfg.StuckNonceMaxBumps,
				AutoReplace: cfg.StuckNonceAutoReplace,
			},
			logger,
		)
		logger.Info("blob mode: eip-4844 (beacon)")
	default:
		chainClient.Close()
		return nil, fmt.Errorf("unsupported BLOB_MODE %q", blobMode)
	}

	// Internal profiles need a Redis client for heartbeat, Asynq queues (or
	// the sortition heartbeat monitor), and direct response publishing.
	// External profile (sortition + gateway URL) does all three via the
	// gateway, so Redis is skipped unless BLOB_MODE=redis already dialed one.
	if cfg.WorkerGatewayURL == "" && redisClient == nil {
		redisOpts, err = redisOptions(cfg)
		if err != nil {
			chainClient.Close()
			return nil, err
		}
		redisClient = redis.NewClient(redisOpts)
	}

	// Redis already dialed above

	// Shared job counter between pipeline handler and heartbeat monitor
	jobCounter := &atomic.Int32{}

	// Prometheus metrics. Owns its own registry — no global pollution.
	// MaxJobs is set immediately because it's a config-derived constant;
	// Bind wires GaugeFunc/CounterFunc collectors to the live atomics on
	// jobCounter, coordinator, and stuckTracker so each scrape reflects
	// current state without any background goroutine.
	metricsCollector := metrics.New(cfg.SupportedModels)
	metricsCollector.MaxJobs.Set(float64(cfg.MaxConcurrentJobs))
	if err := metricsCollector.Bind(
		jobCounter,
		func() int { return coordinator.Inflight(chain.ClassBlob) },
		func() int { return coordinator.Inflight(chain.ClassLegacy) },
		coordinator.OrphanCount,
		stuckTracker.Size,
		stuckTracker.MaxConsecutiveHits,
	); err != nil {
		// Bind only fails on duplicate-call; can't happen here unless someone
		// shares the *Metrics across two service.New invocations, which is
		// itself a bug. Surface loudly.
		chainClient.Close()
		return nil, fmt.Errorf("metrics.Bind: %w", err)
	}

	// Retry-safety checkpoint store. Backed by the same Redis client so
	// cache records ride the same connection pool as heartbeat and
	// response pub/sub. Tombstone TTL is fixed at 10 minutes — long enough
	// that a late retry observes "completed" via the cached record, short
	// enough that stale entries don't accumulate.
	// In gateway+beacon mode redisClient is nil — skip checkpoints (the
	// handler treats nil checkpoints as a no-op).
	var checkpoints *pipeline.CheckpointStore
	if redisClient != nil {
		checkpoints = pipeline.NewCheckpointStore(
			redisClient,
			cfg.CheckpointTTL,
			10*time.Minute,
			cfg.CheckpointMaxBytes,
		)
	}

	// Release subsystem. The Store opens with chain/contract/worker
	// identity — mismatches fail loudly so a worker can never settle the
	// wrong chain's jobs. The Tracker is wired into the pipeline handler
	// below regardless of cfg.ReleaseEnabled; if the scheduler is off, the
	// Tracker still records eligibility so worker-cli release can settle
	// later.
	releaseStore, err := release.NewFileStore(cfg.ReleaseStatePath, release.StoreIdentity{
		ChainID:       uint64(cfg.ChainID),
		JobRegistry:   cfg.JobRegistryAddress,
		WorkerAddress: workerAddr,
	}, logger)
	if err != nil {
		if redisClient != nil {
			_ = redisClient.Close()
		}
		chainClient.Close()
		return nil, fmt.Errorf("open release store: %w", err)
	}
	releaseTracker := release.NewTracker(releaseStore, logger)
	chainClient.SetDisputeWindowCacheTTL(cfg.ReleaseDisputeWindowCacheTTL)

	releaseCfg := buildReleaseConfig(cfg)
	releaseMetrics := releaseMetricsAdapter{m: metricsCollector}
	var releaseScheduler *release.Scheduler
	var releaseReconciler *release.Reconciler
	if cfg.ReleaseEnabled {
		releaseReconciler = release.NewReconciler(releaseStore, chainClient, workerAddr, releaseCfg, logger)
		releaseReconciler.SetMetrics(releaseMetrics)
		// Run a startup reconciliation pass best-effort. Errors are logged
		// but never fatal — the periodic reconciler retries on its own
		// timer.
		startupRecCtx, startupRecCancel := context.WithTimeout(context.Background(), 30*time.Second)
		if recErr := releaseReconciler.Run(startupRecCtx); recErr != nil {
			logger.Warn("startup reconciliation failed; periodic reconciler will retry",
				"error", recErr)
		}
		startupRecCancel()
		releaseScheduler = release.NewScheduler(releaseStore, chainClient, workerAddr, releaseCfg, logger)
		releaseScheduler.SetMetrics(releaseMetrics)
	}

	// Voice sidecar client (whisper STT / Kokoro TTS). Built once and
	// shared by both handlers; installed via SetVoiceEngine so the pipeline
	// constructor stays unchanged. Nil when both features are off, which
	// leaves every voice path inert.
	var voiceEngine pipeline.VoiceEngine
	if cfg.STTEnabled || cfg.TTSEnabled {
		voiceEngine = voice.New(cfg.STTSidecarURL, cfg.TTSSidecarURL, cfg.STTTimeout, cfg.TTSTimeout)
		logger.Info(
			"voice sidecars configured",
			"sttEnabled", cfg.STTEnabled,
			"sttURL", cfg.STTSidecarURL,
			"ttsEnabled", cfg.TTSEnabled,
			"ttsURL", cfg.TTSSidecarURL,
		)
	}

	// Job pipeline handler
	var searcher search.Searcher
	if cfg.SearchEnabled {
		searcher = search.NewTavilyClient(cfg.TavilyURL, cfg.TavilyAPIKey, cfg.SearchTimeout)
	}
	// Capability tokens advertised in every heartbeat, Redis or gateway.
	capabilities := []string{}
	if cfg.SearchEnabled && cfg.TavilyAPIKey != "" {
		capabilities = append(capabilities, registration.SearchCapability)
	}

	// External profile: replace the direct-Redis publisher with the gateway
	// stream. The client is reused for heartbeat and drain in runSortitionMode.
	var extGwClient *gw.Client
	var extStreamPub *gw.StreamPublisher
	var publisher pipeline.ResponsePublisher
	deliveryLabel := metrics.DeliveryAsynq
	if cfg.SortitionEnabled && cfg.WorkerGatewayURL != "" {
		extGwClient = gw.NewClient(cfg.WorkerGatewayURL, signingKey, logger)
		gwAuthCtx, gwAuthCancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := extGwClient.Authenticate(gwAuthCtx)
		gwAuthCancel()
		if err != nil {
			if redisClient != nil {
				_ = redisClient.Close()
			}
			chainClient.Close()
			return nil, fmt.Errorf("authenticate with worker-gateway: %w", err)
		}
		extStreamPub = gw.NewStreamPublisher(extGwClient, logger)
		publisher = extStreamPub
		deliveryLabel = metrics.DeliveryGateway
	}

	handler := pipeline.NewJobHandler(
		chainClient,
		blobFetcher,
		blobSubmitter,
		sessionKeyStore,
		ollamaClient,
		redisClient,
		signingKey,
		ecdhKey,
		jobCounter,
		logger,
		pipeline.HandlerConfig{
			AckTxTimeout:         cfg.AckTxTimeout,
			BlobTxTimeout:        cfg.BlobTxTimeout,
			RedisPublishTimeout:  cfg.RedisPublishTimeout,
			ModelIDToName:        modelIDToName,
			ChainID:              big.NewInt(cfg.ChainID),
			JobRegistryAddr:      cfg.JobRegistryAddress,
			AckOverlapEnabled:    cfg.AckOverlapEnabled,
			StreamEnabled:        cfg.OllamaStream,
			StreamReasoning:      cfg.StreamReasoning,
			StreamChunkTokens:    cfg.StreamChunkTokens,
			StreamChunkInterval:  cfg.StreamChunkInterval,
			ModelOptions:         cfg.ModelOptions,
			PublicOutput:         cfg.PublicOutputEnabled,
			PublicMaxNumCtx:      cfg.OllamaNumCtx,
			PublicMaxNumPredict:  cfg.OllamaNumPredict,
			DeadlineGuardEnabled: cfg.DeadlineGuardEnabled,
			SettleReserve:        cfg.SettleReserve,
			CompletionReserve:    cfg.CompletionReserve,
			MinInferenceBudget:   cfg.MinInferenceBudget,
			STTEnabled:           cfg.STTEnabled,
			TTSEnabled:           cfg.TTSEnabled,
			TTSVoice:             cfg.TTSVoice,
			SpeechModelName:      cfg.SpeechModelName,
			TTSMaxChars:          cfg.TTSMaxChars,
			TTSTimeout:           cfg.TTSTimeout,
			SearchMaxResults:     cfg.SearchMaxResults,
			SearchTimeout:        cfg.SearchTimeout,
		},
		publisher, // nil for internal profiles — fallback wires RedisResponsePublisher
		checkpoints,
		metricsCollector,
		deliveryLabel,
		searcher,
	)
	handler.SetReleaseTracker(releaseTracker)
	if voiceEngine != nil {
		handler.SetVoiceEngine(voiceEngine)
	}
	// A chat job's earlier jobs come from the chain on every intake, as the
	// disputer finds them to re-run the job, never from a dispatcher's index.
	handler.SetPriorJobLister(chainClient)
	handler.SetAbandonFailedJobs(cfg.AbandonFailedJobs)

	// --- Gateway mode: skip Asynq and direct Redis heartbeat ---
	// SortitionEnabled takes precedence: if both are set we already warned above
	// and fall through to the direct-Redis path so the monitor and sortition
	// watchers are constructed there.
	if cfg.WorkerGatewayURL != "" && !cfg.SortitionEnabled {
		gwClient := gw.NewClient(cfg.WorkerGatewayURL, signingKey, logger)

		gwCtx, gwCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer gwCancel()
		if err := gwClient.Authenticate(gwCtx); err != nil {
			if redisClient != nil {
				_ = redisClient.Close()
			}
			chainClient.Close()
			return nil, fmt.Errorf("authenticate with worker-gateway: %w", err)
		}

		// Create handler with a gateway-based response publisher.
		// RedisPublishTimeout is intentionally omitted from HandlerConfig: gateway
		// mode publishes via gwPublisher (HTTP), which has its own timeout via
		// gwClient.httpClient. checkpoints is shared with the direct-mode handler
		// (would be, if both ran together) — the store is jobID-keyed and stateless,
		// so the cache benefits any redelivered job regardless of delivery channel.
		gwPublisher := &gatewayResponsePublisher{client: gwClient, logger: logger, metrics: metricsCollector}
		gwHandler := pipeline.NewJobHandler(
			chainClient,
			blobFetcher,
			blobSubmitter,
			sessionKeyStore,
			ollamaClient,
			redisClient,
			signingKey,
			ecdhKey,
			jobCounter,
			logger,
			// StreamEnabled is deliberately omitted: gatewayResponsePublisher
			// reports SupportsChunks()==false, so the handler would skip
			// streaming anyway. See that type's doc comment.
			pipeline.HandlerConfig{
				AckTxTimeout:      cfg.AckTxTimeout,
				BlobTxTimeout:     cfg.BlobTxTimeout,
				ModelIDToName:     modelIDToName,
				ChainID:           big.NewInt(cfg.ChainID),
				JobRegistryAddr:   cfg.JobRegistryAddress,
				AckOverlapEnabled: cfg.AckOverlapEnabled,
				// MODEL_OPTIONS applies in gateway mode too: tier caps are
				// generation parameters, independent of the delivery channel.
				ModelOptions:        cfg.ModelOptions,
				PublicOutput:        cfg.PublicOutputEnabled,
				PublicMaxNumCtx:     cfg.OllamaNumCtx,
				PublicMaxNumPredict: cfg.OllamaNumPredict,
				// The deadline guard matters just as much in gateway mode:
				// the gateway retries failed jobs with its own backoff, and
				// every guard abort is cheap (pre-inference), so the
				// redundant gateway retries cost nothing.
				DeadlineGuardEnabled: cfg.DeadlineGuardEnabled,
				SettleReserve:        cfg.SettleReserve,
				CompletionReserve:    cfg.CompletionReserve,
				MinInferenceBudget:   cfg.MinInferenceBudget,
				// Voice: STT works in gateway mode (it runs before
				// inference, independent of the publisher). TTS stays
				// inert here because gatewayResponsePublisher reports
				// SupportsChunks()==false, so there is no streamer to
				// carry the audio frame - the pipeline logs and skips.
				STTEnabled:       cfg.STTEnabled,
				TTSEnabled:       cfg.TTSEnabled,
				TTSVoice:         cfg.TTSVoice,
				SpeechModelName:  cfg.SpeechModelName,
				TTSMaxChars:      cfg.TTSMaxChars,
				TTSTimeout:       cfg.TTSTimeout,
				SearchMaxResults: cfg.SearchMaxResults,
				SearchTimeout:    cfg.SearchTimeout,
			},
			gwPublisher,
			checkpoints,
			metricsCollector,
			metrics.DeliveryGateway,
			searcher,
		)
		gwHandler.SetReleaseTracker(releaseTracker)
		if voiceEngine != nil {
			gwHandler.SetVoiceEngine(voiceEngine)
		}
		gwHandler.SetPriorJobLister(chainClient)
		gwHandler.SetAbandonFailedJobs(cfg.AbandonFailedJobs)

		logger.Info(
			"worker service initialized (gateway mode)",
			"address", workerAddr.Hex(),
			"gateway", cfg.WorkerGatewayURL,
			"models", len(modelIDs),
		)

		// Seed the coordinator from the chain's pending-vs-latest nonce gap
		// so gateway mode also recovers from a previous crash's stuck txs.
		seedCtx, seedCancel := context.WithTimeout(context.Background(), 5*time.Second)
		pendingNonce, perr := chainClient.EthClient().PendingNonceAt(seedCtx, workerAddr)
		latestNonce, lerr := chainClient.EthClient().NonceAt(seedCtx, workerAddr, nil)
		seedCancel()
		if perr == nil && lerr == nil {
			coordinator.Seed(pendingNonce, latestNonce)
		} else {
			logger.Warn(
				"coordinator seed skipped — pending/latest nonce read failed",
				"pendingErr", perr,
				"latestErr", lerr,
				"hint", "first legacy broadcast may race a stuck pool tx; existing ShouldResetNonceOnSendError will recover",
			)
		}

		return &Service{
			cfg:               cfg,
			workerAddr:        workerAddr,
			chainClient:       chainClient,
			coordinator:       coordinator,
			redis:             redisClient,
			sessionKeyStore:   sessionKeyStore,
			jobCounter:        jobCounter,
			logger:            logger,
			metrics:           metricsCollector,
			metricsServer:     buildMetricsServer(cfg, metricsCollector),
			gwClient:          gwClient,
			gwHandler:         gwHandler,
			advertisedModels:  modelHexStrings,
			advertisedCaps:    capabilities,
			gpuProber:         hwinfo.NewProber(cfg.OllamaURL, time.Minute),
			runtimeProber:     runtimeProber,
			health:            health,
			releaseStore:      releaseStore,
			releaseTracker:    releaseTracker,
			releaseScheduler:  releaseScheduler,
			releaseReconciler: releaseReconciler,
		}, nil
	}

	// --- Direct Redis mode (default) ---

	// Asynq server — listens on worker-specific queue. Not constructed in
	// sortition mode; asynqSrv stays nil so the shutdown nil-guard holds.
	var asynqSrv *asynq.Server
	var mux *asynq.ServeMux
	var queueName string
	if !cfg.SortitionEnabled {
		// Queue name must match dispatcher's workerQueueName(): "worker:{lowercase_hex_with_0x}"
		queueName = fmt.Sprintf("worker:%s", strings.ToLower(workerAddr.Hex()))
		asynqSrv = asynq.NewServer(
			asynqRedisClientOptFromRedisOptions(redisOpts),
			asynq.Config{
				Concurrency: cfg.MaxConcurrentJobs,
				Queues:      map[string]int{queueName: 1},
			},
		)
		mux = asynq.NewServeMux()
		mux.HandleFunc(pipeline.TaskTypeJobInference, handler.HandleTask)
	}

	// Heartbeat monitor — shared job counter for dynamic ActiveJobs/MaxJobs
	monitorCfg := heartbeat.MonitorConfig{
		Interval:  cfg.HeartbeatInterval,
		OllamaURL: cfg.OllamaURL,
	}

	// Heartbeat: internal profiles advertise via Redis; the external profile
	// heartbeats through the gateway HTTP API in runSortitionMode instead.
	addrHex := checksumHexNoPrefix(workerAddr)
	gpuProber := hwinfo.NewProber(cfg.OllamaURL, time.Minute)
	var monitor *heartbeat.Monitor
	if redisClient != nil {
		monitor = heartbeat.NewMonitor(redisClient, monitorCfg, addrHex, modelHexStrings, capabilities, jobCounter, cfg.MaxConcurrentJobs, logger, metricsCollector)
		monitor.SetGPUProber(gpuProber)
		monitor.SetRuntime(runtimeProber)
		monitor.SetHealth(health)

		// Gate startup on a real heartbeat write
		startCtx, startCancel := context.WithTimeout(context.Background(), startupHeartbeatTimeout)
		defer startCancel()
		if err := monitor.EmitOnce(startCtx); err != nil {
			_ = redisClient.Close()
			chainClient.Close()
			return nil, fmt.Errorf("initial heartbeat write failed — check Redis config: %w", err)
		}
	}

	logger.Info(
		"worker service initialized",
		"address", workerAddr.Hex(),
		"models", len(modelIDs),
		"maxConcurrentJobs", cfg.MaxConcurrentJobs,
		"queue", queueName,
		"ackTxTimeout", cfg.AckTxTimeout.String(),
		"ackOverlapEnabled", cfg.AckOverlapEnabled,
		"blobTxTimeout", cfg.BlobTxTimeout.String(),
		"minExpectedTaskBudget", (cfg.AckTxTimeout + cfg.BlobTxTimeout + 10*time.Second).String(),
		"stuckNonceThreshold", cfg.StuckNonceThreshold,
		"stuckNonceMaxBumps", cfg.StuckNonceMaxBumps,
		"stuckNonceAutoReplace", cfg.StuckNonceAutoReplace,
	)

	// Seed the coordinator from the chain's pending-vs-latest nonce gap.
	// If the previous process crashed between SendTransaction and WaitMined,
	// geth's reserver still holds those pending txs and our fresh in-memory
	// coordinator must block cross-class broadcasts until the pool drains.
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	pendingNonce, perr := chainClient.EthClient().PendingNonceAt(seedCtx, workerAddr)
	latestNonce, lerr := chainClient.EthClient().NonceAt(seedCtx, workerAddr, nil)
	seedCancel()
	if perr == nil && lerr == nil {
		coordinator.Seed(pendingNonce, latestNonce)
	} else {
		logger.Warn(
			"coordinator seed skipped — pending/latest nonce read failed",
			"pendingErr", perr,
			"latestErr", lerr,
			"hint", "first legacy broadcast may race a stuck pool tx; existing ShouldResetNonceOnSendError will recover",
		)
	}

	// --- Sortition mode: flag-gated third intake ---
	// Construct the chain-watcher pair when SortitionEnabled. Both watchers share
	// a single CursorStore (dir-backed), the shared jobCounter, and the pipeline
	// handler as their job sink. Gateway/direct paths above are skipped when
	// SortitionEnabled is true; asynqSrv is nil (gated above) and gwClient is
	// nil, so Run dispatches to runSortitionMode instead.
	var sessionWatcher *sortition.SessionWatcher
	var jobWatcher *sortition.JobWatcher
	if cfg.SortitionEnabled {
		cursorStore, csErr := sortition.NewCursorStore(cfg.SortitionStateDir)
		if csErr != nil {
			_ = redisClient.Close()
			chainClient.Close()
			return nil, fmt.Errorf("open sortition cursor store: %w", csErr)
		}
		// Best-effort capability self-declaration ("self-contained" always,
		// "search" on the same predicate that advertises it in the heartbeat),
		// then one read of the final mask for the watcher's politeness skip.
		// Every failure degrades to an empty mask — unconstrained requests
		// stay claimable and the on-chain claimSession check remains the
		// guarantee for constrained ones.
		desiredCaps := registration.DesiredCapabilities(
			cfg.SearchEnabled && cfg.TavilyAPIKey != "", cfg.PublicOutputEnabled, cfg.ExactProfile,
		)
		capCtx, capCancel := context.WithTimeout(context.Background(), 30*time.Second)
		registration.NewManager(chainClient, workerAddr, nil, logger).EnsureCapabilities(capCtx, desiredCaps)
		capCancel()
		if len(cfg.WorkerPrices) > 0 {
			registration.EnsurePrices(context.Background(), chainClient, workerAddr, cfg.WorkerPrices, logger)
		}
		// Fresh budget for the read-back: when EnsureCapabilities actually
		// broadcast (first boot with a new predicate), WaitMined may have eaten
		// most of capCtx — reusing it would fail the read and pin ownCaps to 0
		// for the whole process lifetime, silently skipping constrained sessions.
		readCtx, readCancel := context.WithTimeout(context.Background(), 30*time.Second)
		ownCaps, capErr := chainClient.GetWorkerCapabilities(readCtx, workerAddr)
		readCancel()
		if capErr != nil {
			logger.Warn("worker capability mask read failed; watcher runs with empty mask", "error", capErr)
			ownCaps = big.NewInt(0)
		}

		checker := ecdhKeyChecker{key: ecdhKey}
		sessionWatcher = sortition.NewSessionWatcher(sortition.SessionWatcherOpts{
			Client:          chainClient,
			Cursor:          cursorStore,
			Worker:          workerAddr,
			JobCounter:      jobCounter,
			MaxConcurrent:   cfg.MaxConcurrentJobs,
			ChunkSize:       cfg.SortitionChunkSize,
			Confirmations:   cfg.SortitionConfirmations,
			PollInterval:    cfg.SortitionPollInterval,
			Logger:          logger,
			OwnCapabilities: ownCaps,
			LookbackBlocks:  cfg.SortitionSessionLookbackBlocks,

			MaxRequestAgeBlocks: cfg.SortitionMaxRequestAgeBlocks,
			AdoptTimeoutBlocks:  cfg.SortitionAdoptTimeoutBlocks,
			DeclineWhenFull:     cfg.SortitionDeclineWhenFull,
		})
		jobWatcher = sortition.NewJobWatcher(sortition.JobWatcherOpts{
			Client:            chainClient,
			KeyChecker:        checker,
			Sink:              handler,
			Cursor:            cursorStore,
			Worker:            workerAddr,
			JobCounter:        jobCounter,
			MaxConcurrent:     cfg.MaxConcurrentJobs,
			ChunkSize:         cfg.SortitionChunkSize,
			Confirmations:     cfg.SortitionConfirmations,
			SessionRetryLimit: cfg.SortitionSessionRetryLimit,
			LookbackBlocks:    cfg.SortitionSessionLookbackBlocks,
			PollInterval:      cfg.SortitionPollInterval,
			Logger:            logger,
		})
		logger.Info(
			"sortition mode enabled",
			"sessionManagerAddress", cfg.SessionManagerAddress.Hex(),
			"stateDir", cfg.SortitionStateDir,
		)
	} else if len(cfg.WorkerPrices) > 0 {
		// Prices are a SessionManager (sortition) term; a dispatcher-assigned
		// session is charged the governance fee whatever the worker asks.
		logger.Warn("WORKER_PRICES is set but sortition is off: prices are not declared, and jobs earn the on-chain fee",
			"hint", "set SORTITION_ENABLED=true to claim sessions at your own price")
	}

	return &Service{
		cfg:               cfg,
		workerAddr:        workerAddr,
		chainClient:       chainClient,
		coordinator:       coordinator,
		redis:             redisClient,
		monitor:           monitor,
		asynqServer:       asynqSrv,
		asynqMux:          mux,
		sessionKeyStore:   sessionKeyStore,
		jobCounter:        jobCounter,
		logger:            logger,
		metrics:           metricsCollector,
		metricsServer:     buildMetricsServer(cfg, metricsCollector),
		releaseStore:      releaseStore,
		releaseTracker:    releaseTracker,
		releaseScheduler:  releaseScheduler,
		releaseReconciler: releaseReconciler,
		sessionWatcher:    sessionWatcher,
		jobWatcher:        jobWatcher,
		gwClient:          extGwClient,
		streamPub:         extStreamPub,
		advertisedModels:  modelHexStrings,
		advertisedCaps:    capabilities,
		gpuProber:         gpuProber,
		runtimeProber:     runtimeProber,
		health:            health,
	}, nil
}

// buildMetricsServer returns the configured Prometheus HTTP server, or nil
// if metrics are disabled via empty MetricsListenAddr. Constructed here
// rather than inline in New() so both the direct and gateway paths share
// the same configuration logic.
func buildMetricsServer(cfg *config.Config, m *metrics.Metrics) *http.Server {
	if cfg.MetricsListenAddr == "" {
		return nil
	}
	return m.Server(cfg.MetricsListenAddr)
}

// startMetricsServer launches the Prometheus /metrics HTTP listener in a
// background goroutine. No-op when metricsServer is nil (cfg disabled the
// endpoint). Errors are logged but never returned — the main lifecycle
// must continue serving jobs even if observability fails.
func (s *Service) startMetricsServer() {
	if s.metricsServer == nil {
		s.logger.Info("metrics endpoint disabled (WORKER_METRICS_ADDR is empty)")
		return
	}
	s.logger.Info("starting metrics endpoint", "addr", s.metricsServer.Addr)
	go func() {
		if err := s.metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error(
				"metrics endpoint failed (job processing continues)",
				"addr", s.metricsServer.Addr,
				"error", err,
			)
		}
	}()
}

// gatewayResponsePublisher publishes responses via the worker-gateway HTTP API.
//
// Incremental delivery is not available on this path. The gateway's
// POST /api/jobs/{jobId}/response handler forwards Sequence and TotalChunks
// but hardcodes the pub/sub frame's Type to `complete`, so a delta sent
// through it would reach the consumer as a terminal frame and finalize the
// message early. Until the gateway can carry a frame type, SupportsChunks
// returns false and gateway-mode workers keep the single-frame behaviour.
type gatewayResponsePublisher struct {
	client  *gw.Client
	logger  *slog.Logger
	metrics *metrics.Metrics
}

func (p *gatewayResponsePublisher) PublishResponse(
	ctx context.Context,
	jobID, sessionID uint64,
	correlationID string,
	signature string,
	ciphertext []byte,
	totalFrames uint32,
) {
	if totalFrames == 0 {
		totalFrames = 1
	}
	if err := p.client.PublishResponse(ctx, jobID, sessionID, correlationID, signature, ciphertext, totalFrames, totalFrames); err != nil {
		p.logger.Warn("gateway response publish failed (non-fatal)", "jobID", jobID, "error", err)
		if p.metrics != nil {
			p.metrics.RedisPublishFailures.Inc()
		}
	}
}

func (p *gatewayResponsePublisher) PublishMetadata(
	_ context.Context,
	jobID, _ uint64,
	_ string,
	_ []byte,
) {
	// v1 no-op: gateway mode routes metadata via the relay's Redis pub/sub path,
	// not HTTP. Citations are best-effort; missing them does not break job delivery.
	p.logger.Debug("gateway: metadata publish skipped (v1 no-op)", "jobID", jobID)
}

// PublishError is a deliberate no-op: the gateway's response endpoint
// forces every frame to `complete`, so an error sent through it would reach
// the consumer as an empty final answer.
func (p *gatewayResponsePublisher) PublishError(_ context.Context, jobID, _ uint64, _ string) {
	p.logger.Debug("gateway: error frame not sent (endpoint cannot carry a frame type)", "jobID", jobID)
}

// PublishChunk is unreachable in practice — SupportsChunks() is false, so
// the handler never builds a chunk streamer for this publisher. It is
// implemented defensively rather than left to panic if that gating ever
// changes.
func (p *gatewayResponsePublisher) PublishChunk(
	_ context.Context,
	jobID, _ uint64,
	_ string,
	sequence uint32,
	kind pkgtypes.FrameKind,
	_ []byte,
) {
	p.logger.Warn(
		"gateway publisher cannot emit chunk frames; dropping delta",
		"jobID", jobID,
		"sequence", sequence,
		"kind", kind.Normalize(),
	)
}

func (p *gatewayResponsePublisher) SupportsChunks() bool { return false }

// Run starts the heartbeat goroutine and Asynq server (or gateway poll loop),
// waits for SIGINT/SIGTERM, then gracefully shuts down.
func (s *Service) Run(ctx context.Context) error {
	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()

	sigCtx, stop := signal.NotifyContext(runCtx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Metrics endpoint runs in all modes. Non-fatal: a bind failure or
	// transient ListenAndServe error logs loudly but does not stop job
	// processing — observability outages must not cascade into job
	// outages. Shutdown is handled in s.shutdown() via srv.Shutdown(ctx).
	s.startMetricsServer()

	// Sortition mode takes precedence — checked before gateway/direct.
	if s.sessionWatcher != nil {
		return s.runSortitionMode(sigCtx, runCancel)
	}

	// Gateway mode: poll loop + gateway heartbeat
	if s.gwClient != nil {
		return s.runGatewayMode(sigCtx, runCancel)
	}

	// Direct Redis mode
	s.monitor.Start(runCtx)
	s.startReleaseSubsystem(runCtx)

	asynqErrCh := make(chan error, 1)
	go func() {
		asynqErrCh <- s.asynqServer.Run(s.asynqMux)
	}()

	s.logger.Info("worker sidecar running — waiting for shutdown signal")
	var runErr error

	select {
	case <-sigCtx.Done():
		stop()
	case err := <-asynqErrCh:
		runCancel()
		stop()
		if err != nil {
			runErr = fmt.Errorf("asynq server: %w", err)
			s.logger.Error("asynq server exited unexpectedly", "error", err)
		} else {
			runErr = fmt.Errorf("asynq server exited unexpectedly")
			s.logger.Error("asynq server exited unexpectedly")
		}
	}

	s.logger.Info("shutdown signal received, stopping gracefully")

	// Set the drain marker BEFORE asynq.Shutdown waits for in-flight jobs.
	// New sessions stop being routed to this worker while existing jobs
	// drain naturally. Use a fresh context — sigCtx is cancelled.
	s.markDrainOnShutdown(false)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
	defer cancel()

	shutdownErr := s.shutdown(shutdownCtx)

	if shutdownErr != nil {
		s.logger.Error("worker sidecar stopped with shutdown errors", "error", shutdownErr)
		return errors.Join(runErr, shutdownErr)
	}

	s.logger.Info("worker sidecar stopped cleanly")
	return runErr
}

// gatewayHeartbeatLoop advertises liveness via the gateway HTTP API. Used by
// legacy gateway mode and the external sortition profile (no direct Redis).
func (s *Service) gatewayHeartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.HeartbeatInterval)
	defer ticker.Stop()
	startedAt := time.Now()
	probe := &http.Client{Timeout: 2 * time.Second}
	for {
		payload := s.gatewayHeartbeatPayload(ctx, heartbeat.CheckOllama(ctx, probe, s.cfg.OllamaURL), time.Since(startedAt))
		if err := s.gwClient.SendHeartbeat(ctx, payload); err != nil {
			s.logger.Warn("gateway heartbeat failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// gatewayHeartbeatPayload advertises what the Redis monitor does: the
// dispatcher routes search sessions on capabilities and protocolVersion, and
// the explorer compares models against the on-chain eligible set. Status and
// uptime are measured by the caller: the consumer API stops offering a worker
// whose runtime reports "unreachable", so a constant here would keep a worker
// with a dead Ollama in rotation.
func (s *Service) gatewayHeartbeatPayload(ctx context.Context, ollamaStatus string, uptime time.Duration) gw.HeartbeatPayload {
	p := gw.HeartbeatPayload{
		ActiveJobs:      int(s.jobCounter.Load()),
		MaxJobs:         s.cfg.MaxConcurrentJobs,
		Models:          s.advertisedModels,
		Capabilities:    s.advertisedCaps,
		ProtocolVersion: pkgtypes.WorkerProtocolVersion,
		OllamaStatus:    ollamaStatus,
		Uptime:          int64(uptime.Seconds()),
		WorkerVersion:   hwinfo.WorkerVersion(),
	}
	if s.runtimeProber != nil {
		rt := s.runtimeProber.Report(ctx)
		p.Runtime = &rt
	}
	if s.health != nil {
		if err := s.health.Touch(time.Now()); err != nil {
			s.logger.Warn("health state not saved", "error", err)
		}
		st := s.health.Snapshot()
		p.ServiceSince, p.Restarts = st.ServiceSince, st.Restarts
	}
	if s.gpuProber != nil {
		gpu := s.gpuProber.Report(ctx)
		p.GPU = &gpu
		p.GPUUtil = gpu.Utilization()
		p.GPUMemTotalMb, p.GPUMemUsedMb = gpu.MemoryMiB()
	}
	return p
}

// runGatewayMode runs the worker in gateway mode: connects to the worker-gateway
// via WebSocket for instant job delivery, and sends heartbeats via HTTP.
func (s *Service) runGatewayMode(ctx context.Context, cancel context.CancelFunc) error {
	s.logger.Info("worker sidecar running (gateway mode) — waiting for shutdown signal")

	// Release subsystem runs identically in both modes.
	s.startReleaseSubsystem(ctx)

	// Heartbeat loop (HTTP POST, unchanged)
	go s.gatewayHeartbeatLoop(ctx)

	// Job stream via WebSocket (BRPOP-backed, instant delivery)
	go s.gwClient.StreamJobs(ctx, s.cfg.MaxConcurrentJobs, func(jobCtx context.Context, job pipeline.JobPayload) error {
		if err := s.gwHandler.HandleJobPayload(jobCtx, job); err != nil {
			s.logger.Error("gateway job processing failed", "jobID", job.JobID, "error", err)
			return err
		}
		return nil
	})

	<-ctx.Done()
	s.logger.Info("shutdown signal received, stopping gracefully")

	// Set the drain marker via the gateway BEFORE shutdown closes the
	// gateway client. New sessions stop being routed; in-flight stream
	// jobs continue draining via the WebSocket reader until ctx
	// propagation closes it.
	s.markDrainOnShutdown(true)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
	defer shutdownCancel()
	return s.shutdown(shutdownCtx)
}

// runSortitionMode runs the worker in sortition mode: the SessionWatcher polls
// the chain for SessionRequested events and claims eligible sessions; the
// JobWatcher serves their JobSubmitted events directly into the pipeline.
// No dispatcher or worker-gateway is involved.
func (s *Service) runSortitionMode(ctx context.Context, _ context.CancelFunc) error {
	s.logger.Info("worker sidecar running (sortition mode) — waiting for shutdown signal")

	// Release subsystem runs identically across all modes.
	s.startReleaseSubsystem(ctx)

	// Jobs run on their own context: the signal stops claiming and serving
	// new jobs, and the jobs already running keep going until they finish or
	// SHUTDOWN_TIMEOUT runs out.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	// Heartbeat + egress: internal profile uses the Redis monitor; external
	// profile heartbeats over the gateway and runs the response stream. The
	// stream stops at the signal, so a job still running then sends its
	// complete frame over the gateway's HTTP fallback, which does not depend
	// on a queue being flushed before the process exits.
	if s.monitor != nil {
		s.monitor.Start(ctx)
	}
	if s.gwClient != nil {
		go s.gatewayHeartbeatLoop(ctx)
	}
	if s.streamPub != nil {
		go s.streamPub.Run(ctx)
	}

	// Both chain watchers run in background goroutines; Start blocks until
	// ctx is cancelled (ticker loop), so we launch each in its own goroutine.
	// The JobWatcher's Start returns only once its running jobs have.
	go s.sessionWatcher.Start(ctx)
	jobsDone := make(chan struct{})
	go func() {
		defer close(jobsDone)
		s.jobWatcher.Start(ctx, jobCtx)
	}()

	<-ctx.Done()
	s.logger.Info("shutdown signal received, stopping gracefully")

	// Set the drain marker so new sessions stop being routed to this worker
	// while in-flight jobs continue to completion. External profile drains
	// via the gateway; internal profile writes directly to Redis.
	s.markDrainOnShutdown(s.gwClient != nil)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
	defer shutdownCancel()

	// shutdown closes the chain client, Redis and the session keys the jobs
	// use, so it waits for them first. The jobs and shutdown share the one
	// SHUTDOWN_TIMEOUT budget: after a timeout, shutdown's own bounded waits
	// give up at once and Run reports the timeout.
	select {
	case <-jobsDone:
	case <-shutdownCtx.Done():
		s.logger.Warn("SHUTDOWN_TIMEOUT reached, cancelling the jobs still running",
			"activeJobs", s.jobCounter.Load())
		cancelJobs()
		select {
		case <-jobsDone:
		case <-time.After(jobCancelGrace):
			s.logger.Warn("cancelled jobs did not return in time", "grace", jobCancelGrace)
		}
	}
	return s.shutdown(shutdownCtx)
}

// markDrainOnShutdown writes the drain marker as the worker exits. Failure
// is non-fatal — a missing drain marker just means the worker will be
// filtered out by stale-detection (TTL expiry on the heartbeat key)
// instead of by drain. The shutdown sequence proceeds regardless.
//
// gatewayMode selects between writing via the gateway HTTP API (external
// workers) and writing directly to Redis (internal workers).
func (s *Service) markDrainOnShutdown(gatewayMode bool) {
	if gatewayMode {
		if s.gwClient == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), shutdownDrainTimeout)
		defer cancel()
		if err := s.gwClient.SendDrain(ctx); err != nil {
			s.logger.Warn(
				"drain_write_failed",
				"mode", "gateway",
				"worker", s.workerAddr.Hex(),
				"error", err,
			)
			return
		}
		s.logger.Info("drain marker set via gateway", "worker", s.workerAddr.Hex())
		return
	}

	if s.redis == nil {
		return
	}

	// computeDrainTTL bounds its chain RPC to drainTTLLookupTimeout so a
	// hung lookup cannot consume the budget reserved for the Redis write.
	ttl := s.computeDrainTTL()

	// Fresh context for the Redis write so it is not poisoned by the
	// chain RPC's deadline regardless of how long the lookup actually
	// took.
	writeCtx, cancel := context.WithTimeout(context.Background(), shutdownDrainTimeout)
	defer cancel()
	if err := pkgtypes.SetDraining(writeCtx, s.redis, s.workerAddr.Hex(), ttl); err != nil {
		s.logger.Warn(
			"drain_write_failed",
			"mode", "direct",
			"worker", s.workerAddr.Hex(),
			"ttl", ttl,
			"error", err,
		)
		return
	}
	s.logger.Info(
		"drain marker set via redis",
		"worker", s.workerAddr.Hex(),
		"ttl", ttl,
	)
}

// computeDrainTTL derives the drain marker TTL.
//
// Resolution order:
//  1. cfg.DrainTTLOverride (set from LIGHTCHAIN_DRAIN_TTL at startup) —
//     same env var honored by the CLI path, so SIGTERM-driven drain and
//     `lightchain-worker drain` agree.
//  2. AIConfig.getDisputeWindow() + cfg.DrainSlack (LIGHTCHAIN_DRAIN_SLACK,
//     default 2h) from the chain. Bounded by drainTTLLookupTimeout so a
//     hung RPC cannot block shutdown.
//  3. drainTTLFallback if the chain read fails or the chain client is
//     unavailable.
func (s *Service) computeDrainTTL() time.Duration {
	if s.cfg != nil && s.cfg.DrainTTLOverride > 0 {
		return s.cfg.DrainTTLOverride
	}
	if s.chainClient == nil {
		return drainTTLFallback
	}

	lookupCtx, cancel := context.WithTimeout(context.Background(), drainTTLLookupTimeout)
	defer cancel()

	disputeWindow, err := s.chainClient.GetDisputeWindow(lookupCtx)
	if err != nil {
		s.logger.Warn(
			"get dispute window for drain TTL failed; using fallback",
			"fallback", drainTTLFallback,
			"error", err,
		)
		return drainTTLFallback
	}
	return disputeWindow + s.drainSlack()
}

// drainSlack returns cfg.DrainSlack when set, otherwise defaultDrainSlack.
// Keeping the fallback localized here means a future caller that builds a
// Service with cfg=nil (test harness) still gets sane behavior.
func (s *Service) drainSlack() time.Duration {
	if s.cfg != nil && s.cfg.DrainSlack > 0 {
		return s.cfg.DrainSlack
	}
	return defaultDrainSlack
}

// startReleaseSubsystem launches the Scheduler and the periodic Reconciler.
// No-op when ReleaseEnabled=false. Safe to call exactly once per Service.
func (s *Service) startReleaseSubsystem(ctx context.Context) {
	if s.releaseScheduler == nil && s.releaseReconciler == nil {
		s.logger.Info("release subsystem disabled (RELEASE_ENABLED=false); operator must run worker-cli release")
		return
	}
	if s.releaseReconciler != nil {
		s.releaseReconciler.StartPeriodic(ctx)
	}
	if s.releaseScheduler != nil {
		s.releaseScheduler.Start(ctx)
	}
	s.logger.Info(
		"release subsystem started",
		"interval", s.cfg.ReleaseInterval,
		"probe_interval", s.cfg.ReleaseProbeInterval,
		"reconcile_interval", s.cfg.ReleaseReconcileInterval,
	)
}

// shutdown coordinates all cleanup steps within the given context deadline.
func (s *Service) shutdown(ctx context.Context) error {
	var shutdownErr error

	// Stop the metrics endpoint first — its handlers don't hold locks on
	// anything else we need to drain, and stopping it early prevents new
	// scrapes during teardown that might observe inconsistent state.
	if s.metricsServer != nil {
		if err := s.metricsServer.Shutdown(ctx); err != nil {
			s.logger.Warn("metrics server shutdown error (non-fatal)", "error", err)
		}
	}

	// Stop Asynq server — waits for in-flight jobs (nil in gateway and sortition modes)
	if s.asynqServer != nil {
		s.asynqServer.Shutdown()
	}

	// Zero all session keys
	if err := s.sessionKeyStore.ZeroAll(); err != nil {
		s.logger.Error("failed to zero session keys on shutdown", "error", err)
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("zero session keys: %w", err))
	}

	// Stop heartbeat monitor (nil in gateway mode)
	if s.monitor != nil {
		monitorDone := make(chan struct{})
		go func() {
			s.monitor.Stop()
			close(monitorDone)
		}()
		select {
		case <-monitorDone:
		case <-ctx.Done():
			s.logger.Warn("heartbeat monitor stop timed out")
		}
	}

	// Stop release subsystem before closing the chain client, since the
	// scheduler/reconciler goroutines may still be holding a chain call.
	if s.releaseScheduler != nil {
		schedDone := make(chan struct{})
		go func() {
			s.releaseScheduler.Stop()
			close(schedDone)
		}()
		select {
		case <-schedDone:
		case <-ctx.Done():
			s.logger.Warn("release scheduler stop timed out")
		}
	}
	if s.releaseReconciler != nil {
		recDone := make(chan struct{})
		go func() {
			s.releaseReconciler.StopPeriodic()
			close(recDone)
		}()
		select {
		case <-recDone:
		case <-ctx.Done():
			s.logger.Warn("release reconciler stop timed out")
		}
	}
	if s.releaseStore != nil {
		if err := s.releaseStore.Close(); err != nil {
			s.logger.Warn("release store close error", "error", err)
		}
	}

	if s.redis != nil {
		if err := s.redis.Close(); err != nil {
			s.logger.Warn("redis close error", "error", err)
		}
	}

	if s.chainClient != nil {
		s.chainClient.Close()
	}
	if s.coordinator != nil {
		s.coordinator.Close()
	}

	select {
	case <-ctx.Done():
		return errors.Join(shutdownErr, fmt.Errorf("shutdown timeout exceeded: %w", ctx.Err()))
	default:
		return shutdownErr
	}
}

// redisOptions parses the configured Redis URL. The URL stays out of the
// error, which ends up in the log: it can hold the Redis password.
func redisOptions(cfg *config.Config) (*redis.Options, error) {
	opts, err := config.RedisOptions(cfg.RedisURL, cfg.RedisPassword)
	if err != nil {
		return nil, fmt.Errorf("parse Redis URL: %w", err)
	}
	return opts, nil
}

func asynqRedisClientOptFromRedisOptions(opts *redis.Options) asynq.RedisClientOpt {
	return asynq.RedisClientOpt{
		Network:      opts.Network,
		Addr:         opts.Addr,
		Username:     opts.Username,
		Password:     opts.Password,
		DB:           opts.DB,
		DialTimeout:  opts.DialTimeout,
		ReadTimeout:  opts.ReadTimeout,
		WriteTimeout: opts.WriteTimeout,
		PoolSize:     opts.PoolSize,
		TLSConfig:    opts.TLSConfig,
	}
}

// newLogger builds a slog.Logger based on log level and format settings.
func newLogger(level, format string) *slog.Logger {
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: logLevel}
	var handler slog.Handler
	if format == "text" {
		handler = slog.NewTextHandler(os.Stderr, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stderr, opts)
	}
	return slog.New(handler)
}

// modelIDToHex converts a [32]byte model ID to a 0x-prefixed lowercase hex string.
func modelIDToHex(id [32]byte) string {
	return "0x" + hex.EncodeToString(id[:])
}

// checksumHexNoPrefix returns the EIP-55 mixed-case checksummed hex address without 0x prefix.
func checksumHexNoPrefix(addr common.Address) string {
	hex := addr.Hex()
	return hex[2:]
}

// Main runs the worker from its environment configuration until it shuts
// down and returns the process exit code. The sidecar binary and the CLI's
// `run` command both use it, so a host can serve with the CLI binary alone.
func Main() int {
	slog.Info("lightchain worker starting", "build", hwinfo.Build())

	cfg, err := config.Load()
	if err != nil {
		slog.Error("config load failed", "error", err)
		return 1
	}

	if errs := cfg.Validate(); len(errs) > 0 {
		for _, e := range errs {
			slog.Error("config invalid", "field", e)
		}
		slog.Error("config validation failed", "count", len(errs), "fields", strings.Join(errs, "; "))
		return 1
	}

	svc, err := New(cfg)
	if err != nil {
		slog.Error("service init failed", "error", err)
		return 1
	}

	if err := svc.Run(context.Background()); err != nil {
		slog.Error("service exited with error", "error", err)
		return 1
	}
	return 0
}

// checkRuntimePins compares the running engine and weights with the release
// pins. Nothing pinned: nothing to do. A difference (or an engine that cannot
// be read) is fatal only under OLLAMA_PIN_ENFORCE; otherwise it is logged and
// the heartbeat reports it.
func checkRuntimePins(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	if cfg.RuntimePins.Empty() {
		return nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rt, err := runtimepin.Probe(probeCtx, &http.Client{Timeout: 5 * time.Second}, cfg.OllamaURL)
	if err != nil {
		if cfg.RuntimePinEnforce {
			return fmt.Errorf("runtime pins cannot be checked (OLLAMA_PIN_ENFORCE is on): %w", err)
		}
		logger.Warn("runtime pins not checked: engine unreadable", "error", err)
		return nil
	}
	mismatches := runtimepin.Check(cfg.RuntimePins, rt)
	if len(mismatches) == 0 {
		logger.Info("runtime matches its pins", "engineVersion", rt.EngineVersion, "pinnedModels", len(cfg.RuntimePins.Models))
		return nil
	}
	list := make([]string, len(mismatches))
	for i, m := range mismatches {
		list[i] = m.String()
	}
	if cfg.RuntimePinEnforce {
		return fmt.Errorf("runtime differs from its pins (OLLAMA_PIN_ENFORCE is on): %s", strings.Join(list, "; "))
	}
	logger.Warn("runtime differs from its pins", "mismatches", list)
	return nil
}

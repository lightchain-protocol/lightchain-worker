package service

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lightchain/worker/internal/config"
	"github.com/lightchain/worker/internal/healthstate"
	"github.com/lightchain/worker/internal/runtimepin"
)

var pinDigest = strings.Repeat("d4", 32)

func pinEngine(t *testing.T, version string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/version" {
			_, _ = w.Write([]byte(`{"version":"` + version + `"}`))
			return
		}
		_, _ = w.Write([]byte(`{"models":[{"name":"llama3:8b","digest":"sha256:` + pinDigest + `"}]}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func pinCfg(url, version string, enforce bool) *config.Config {
	return &config.Config{
		OllamaURL:         url,
		RuntimePins:       runtimepin.Pins{EngineVersion: version, Models: map[string]string{"llama3:8b": pinDigest}},
		RuntimePinEnforce: enforce,
	}
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// A worker released with pins must not serve from another engine build or
// other weights when told to enforce them; without enforcement it starts and
// the heartbeat carries the difference.
func TestCheckRuntimePins(t *testing.T) {
	t.Parallel()
	srv := pinEngine(t, "0.40.25")
	ctx := context.Background()

	assert.NoError(t, checkRuntimePins(ctx, &config.Config{OllamaURL: "http://127.0.0.1:1", RuntimePinEnforce: false}, quiet), "nothing pinned")
	assert.NoError(t, checkRuntimePins(ctx, pinCfg(srv.URL, "0.40.25", true), quiet), "a match starts")
	assert.NoError(t, checkRuntimePins(ctx, pinCfg(srv.URL, "0.40.24", false), quiet), "a difference only warns without enforce")

	err := checkRuntimePins(ctx, pinCfg(srv.URL, "0.40.24", true), quiet)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "engine: pinned 0.40.24, running 0.40.25")

	wrongWeights := pinCfg(srv.URL, "0.40.25", true)
	wrongWeights.RuntimePins.Models["llama3:8b"] = strings.Repeat("00", 32)
	assert.ErrorContains(t, checkRuntimePins(ctx, wrongWeights, quiet), "llama3:8b: pinned")

	assert.ErrorContains(t, checkRuntimePins(ctx, pinCfg("http://127.0.0.1:1", "0.40.25", true), quiet), "cannot be checked")
	assert.NoError(t, checkRuntimePins(ctx, pinCfg("http://127.0.0.1:1", "0.40.25", false), quiet), "an unreadable engine only warns without enforce")
}

// An external worker's only health channel is the gateway heartbeat, so it
// carries the runtime report and the service period there too.
func TestService_gatewayHeartbeatPayload_carriesRuntimeAndServicePeriod(t *testing.T) {
	t.Parallel()
	srv := pinEngine(t, "0.40.25")
	dir := t.TempDir()
	started := time.Now().Add(-2 * time.Hour)
	first, err := healthstate.Open(dir, 10*time.Minute, started)
	require.NoError(t, err)
	require.NoError(t, first.Touch(time.Now().Add(-time.Minute)))
	health, err := healthstate.Open(dir, 10*time.Minute, time.Now())
	require.NoError(t, err)

	cfg := pinCfg(srv.URL, "0.40.25", true)
	s := &Service{
		cfg:           cfg,
		jobCounter:    &atomic.Int32{},
		logger:        quiet,
		runtimeProber: runtimepin.NewProber(srv.URL, cfg.RuntimePins, []string{"llama3:8b"}, time.Minute),
		health:        health,
	}

	p := s.gatewayHeartbeatPayload(context.Background(), "ready", 5*time.Second)
	require.NotNil(t, p.Runtime)
	assert.Equal(t, runtimepin.Report{Engine: "ollama", EngineVersion: "0.40.25", Models: map[string]string{"llama3:8b": pinDigest}, Pinned: runtimepin.StatusMatch}, *p.Runtime)
	assert.Equal(t, started.Unix(), p.ServiceSince)
	assert.Equal(t, 1, p.Restarts)
	assert.Equal(t, int64(5), p.Uptime, "uptimeSeconds stays the age of the process")
}

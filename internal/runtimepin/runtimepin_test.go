package runtimepin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	digA = strings.Repeat("a1", 32)
	digB = strings.Repeat("b2", 32)
)

// engine serves /api/version and /api/tags like Ollama does.
func engine(t *testing.T, version string, models map[string]string, hits *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		switch r.URL.Path {
		case "/api/version":
			_, _ = w.Write([]byte(`{"version":"` + version + `"}`))
		case "/api/tags":
			var b strings.Builder
			b.WriteString(`{"models":[`)
			first := true
			for name, d := range models {
				if !first {
					b.WriteString(",")
				}
				first = false
				b.WriteString(`{"name":"` + name + `","digest":"` + d + `","size":1}`)
			}
			b.WriteString(`]}`)
			_, _ = w.Write([]byte(b.String()))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestParsePins(t *testing.T) {
	p, err := ParsePins(" v0.40.25 ", "llama3:8b=sha256:"+strings.ToUpper(digA)+" , qwen3:4b="+digB+",")
	require.NoError(t, err)
	assert.Equal(t, "0.40.25", p.EngineVersion)
	assert.Equal(t, map[string]string{"llama3:8b": digA, "qwen3:4b": digB}, p.Models)
	assert.False(t, p.Empty())

	empty, err := ParsePins("", "")
	require.NoError(t, err)
	assert.True(t, empty.Empty())

	for _, bad := range []string{"llama3:8b", "=" + digA, "llama3:8b=abc", "llama3:8b=" + digA[:63] + "g", "a=" + digA + ",a=" + digB} {
		_, err := ParsePins("", bad)
		assert.Error(t, err, bad)
	}
}

func TestProbeAndCheck(t *testing.T) {
	srv := engine(t, "0.40.25", map[string]string{"llama3:8b": digA, "tiny:latest": "sha256:" + digB}, nil)
	rt, err := Probe(context.Background(), srv.Client(), srv.URL)
	require.NoError(t, err)
	assert.Equal(t, "0.40.25", rt.EngineVersion)
	d, ok := rt.Digest("tiny") // a bare name matches the engine's :latest
	assert.True(t, ok)
	assert.Equal(t, digB, d)

	assert.Empty(t, Check(Pins{EngineVersion: "0.40.25", Models: map[string]string{"llama3:8b": digA, "tiny": digB}}, rt))
	assert.Empty(t, Check(Pins{}, rt), "nothing pinned, nothing to differ")

	got := Check(Pins{EngineVersion: "0.40.24", Models: map[string]string{"llama3:8b": digB, "absent:1b": digA}}, rt)
	require.Len(t, got, 3)
	assert.Equal(t, "engine: pinned 0.40.24, running 0.40.25", got[0].String())
	assert.Equal(t, "absent:1b: pinned "+digA+", not present", got[1].String())
	assert.Equal(t, "llama3:8b: pinned "+digB+", running "+digA, got[2].String())
}

func TestProbeFailsOnAnUnreadableEngine(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }))
	defer srv.Close()
	_, err := Probe(context.Background(), srv.Client(), srv.URL)
	assert.ErrorContains(t, err, "engine version")
}

func TestReport(t *testing.T) {
	rt := Runtime{EngineVersion: "0.40.25", Models: map[string]string{"llama3:8b": digA, "other:1b": digB}}
	served := []string{"llama3:8b", "missing:1b"}

	r := NewReport(Pins{}, rt, served)
	assert.Equal(t, Report{Engine: "ollama", EngineVersion: "0.40.25", Models: map[string]string{"llama3:8b": digA}, Pinned: StatusUnpinned}, r)
	assert.Equal(t, StatusMatch, NewReport(Pins{EngineVersion: "0.40.25", Models: map[string]string{"llama3:8b": digA}}, rt, served).Pinned)
	assert.Equal(t, StatusMismatch, NewReport(Pins{EngineVersion: "0.40.24"}, rt, served).Pinned)
	assert.Equal(t, StatusMismatch, NewReport(Pins{Models: map[string]string{"llama3:8b": digB}}, rt, served).Pinned)
	assert.Equal(t, StatusUnknown, UnknownReport().Pinned)
}

func TestProberCachesAGoodReadAndRetriesABadOne(t *testing.T) {
	var hits atomic.Int32
	srv := engine(t, "0.40.25", map[string]string{"llama3:8b": digA}, &hits)
	p := NewProber(srv.URL, Pins{EngineVersion: "0.40.25"}, []string{"llama3:8b"}, time.Hour)
	assert.Equal(t, StatusMatch, p.Report(context.Background()).Pinned)
	assert.Equal(t, StatusMatch, p.Report(context.Background()).Pinned)
	assert.Equal(t, int32(2), hits.Load(), "one read of version and tags, then the cache")

	down := NewProber("http://127.0.0.1:1", Pins{EngineVersion: "0.40.25"}, nil, time.Hour)
	assert.Equal(t, StatusUnknown, down.Report(context.Background()).Pinned)
	assert.True(t, down.at.IsZero(), "a failed read is not cached")
}

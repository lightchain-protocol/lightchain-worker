// Package runtimepin checks that the inference engine and the model weights a
// worker serves are the ones it was released with.
//
// Two workers return the same bytes for the same public-output job only when
// they run the same engine build and the same weights. The official image pins
// both: the engine by version, each model by the digest the engine reports for
// it (the sha256 of the model's manifest, which names every weight layer by its
// own sha256). This package reads what is actually running, compares it with
// the pins, and produces the report a worker publishes in its heartbeat.
package runtimepin

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
)

// Pins is what a release expects to find. The zero value pins nothing.
type Pins struct {
	// EngineVersion is the exact engine version, e.g. "0.40.25". Empty: not pinned.
	EngineVersion string
	// Models maps a model name as the engine lists it (e.g. "llama3:8b") to the
	// lowercase hex sha256 digest of its manifest, without a "sha256:" prefix.
	Models map[string]string
}

// Empty reports whether nothing is pinned.
func (p Pins) Empty() bool { return p.EngineVersion == "" && len(p.Models) == 0 }

// ParsePins reads pins from their configuration strings: version is the exact
// engine version, models is a comma-separated list of name=digest pairs. A
// digest may carry a "sha256:" prefix and must be 64 hex characters.
func ParsePins(version, models string) (Pins, error) {
	p := Pins{EngineVersion: strings.TrimPrefix(strings.TrimSpace(version), "v")}
	for _, pair := range strings.Split(models, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		// The name may itself contain ':' (llama3:8b) but never '='.
		name, digest, ok := strings.Cut(pair, "=")
		name, digest = strings.TrimSpace(name), normalizeDigest(digest)
		if !ok || name == "" {
			return Pins{}, fmt.Errorf("model pin %q is not name=digest", pair)
		}
		if !isSHA256(digest) {
			return Pins{}, fmt.Errorf("model pin %q: digest must be 64 hex characters", pair)
		}
		if p.Models == nil {
			p.Models = make(map[string]string)
		}
		if _, dup := p.Models[name]; dup {
			return Pins{}, fmt.Errorf("model %q is pinned twice", name)
		}
		p.Models[name] = digest
	}
	return p, nil
}

// Runtime is what the engine reports about itself.
type Runtime struct {
	EngineVersion string
	// Models maps each model the engine holds to its manifest digest.
	Models map[string]string
}

// Probe reads the engine's version and model digests (GET /api/version and
// GET /api/tags). The caller's client bounds the wait.
func Probe(ctx context.Context, client *http.Client, baseURL string) (Runtime, error) {
	var v struct {
		Version string `json:"version"`
	}
	if err := getJSON(ctx, client, baseURL+"/api/version", &v); err != nil {
		return Runtime{}, fmt.Errorf("engine version: %w", err)
	}
	var tags struct {
		Models []struct {
			Name   string `json:"name"`
			Digest string `json:"digest"`
		} `json:"models"`
	}
	if err := getJSON(ctx, client, baseURL+"/api/tags", &tags); err != nil {
		return Runtime{}, fmt.Errorf("engine models: %w", err)
	}
	rt := Runtime{EngineVersion: strings.TrimPrefix(v.Version, "v"), Models: make(map[string]string, len(tags.Models))}
	for _, m := range tags.Models {
		rt.Models[m.Name] = normalizeDigest(m.Digest)
	}
	return rt, nil
}

// Digest returns the digest of a model by the name a worker is configured
// with: "llama3" also matches the engine's "llama3:latest".
func (r Runtime) Digest(model string) (string, bool) {
	if d, ok := r.Models[model]; ok {
		return d, true
	}
	d, ok := r.Models[model+":latest"]
	return d, ok
}

// Status of a worker's runtime against its pins.
const (
	StatusMatch    = "match"    // everything pinned is what runs
	StatusMismatch = "mismatch" // something pinned differs or is missing
	StatusUnpinned = "unpinned" // nothing is pinned
	StatusUnknown  = "unknown"  // the engine could not be read
)

// Mismatch is one pin the runtime does not meet.
type Mismatch struct {
	What string // "engine" or the model name
	Want string
	Got  string // empty when the model is missing
}

func (m Mismatch) String() string {
	if m.Got == "" {
		return fmt.Sprintf("%s: pinned %s, not present", m.What, m.Want)
	}
	return fmt.Sprintf("%s: pinned %s, running %s", m.What, m.Want, m.Got)
}

// Check compares a runtime with the pins. The result is sorted, so it reads
// the same on every run.
func Check(p Pins, rt Runtime) []Mismatch {
	var out []Mismatch
	if p.EngineVersion != "" && p.EngineVersion != rt.EngineVersion {
		out = append(out, Mismatch{What: "engine", Want: p.EngineVersion, Got: rt.EngineVersion})
	}
	names := make([]string, 0, len(p.Models))
	for name := range p.Models {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		got, _ := rt.Digest(name)
		if got != p.Models[name] {
			out = append(out, Mismatch{What: name, Want: p.Models[name], Got: got})
		}
	}
	return out
}

// Report is what a worker publishes in its heartbeat: the engine and weights
// it runs, for the models it serves, and how they compare with its pins.
type Report struct {
	Engine        string            `json:"engine"`        // "ollama"
	EngineVersion string            `json:"engineVersion"` // empty when unknown
	Models        map[string]string `json:"models"`        // served model -> manifest digest
	Pinned        string            `json:"pinned"`        // one of the Status constants
}

// NewReport builds the report for the models a worker serves. A served model
// the engine does not hold is left out of Models.
func NewReport(p Pins, rt Runtime, served []string) Report {
	r := Report{Engine: "ollama", EngineVersion: rt.EngineVersion, Models: make(map[string]string, len(served))}
	for _, m := range served {
		if d, ok := rt.Digest(m); ok {
			r.Models[m] = d
		}
	}
	switch {
	case p.Empty():
		r.Pinned = StatusUnpinned
	case len(Check(p, rt)) == 0:
		r.Pinned = StatusMatch
	default:
		r.Pinned = StatusMismatch
	}
	return r
}

// UnknownReport is the report when the engine could not be read.
func UnknownReport() Report {
	return Report{Engine: "ollama", Models: map[string]string{}, Pinned: StatusUnknown}
}

func getJSON(ctx context.Context, client *http.Client, url string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return json.Unmarshal(body, out)
}

func normalizeDigest(d string) string {
	return strings.ToLower(strings.TrimPrefix(strings.TrimSpace(d), "sha256:"))
}

func isSHA256(d string) bool {
	if len(d) != 64 {
		return false
	}
	for _, c := range d {
		isDigit, isHexLetter := c >= '0' && c <= '9', c >= 'a' && c <= 'f'
		if !isDigit && !isHexLetter {
			return false
		}
	}
	return true
}

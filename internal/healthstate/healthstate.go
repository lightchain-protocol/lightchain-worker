// Package healthstate keeps the part of a worker's health that must outlive
// the process: since when it has been in service, and how often it restarted.
//
// A worker's uptimeSeconds is the age of its process, so an upgrade or a crash
// resets it to zero and an observer cannot tell a one-minute restart from a
// worker that was away for a day. This package records, in a small file, the
// start of the current service period and the last time the worker was seen
// alive. A restart that comes back within the grace period continues the
// period and is counted; a longer absence starts a new one.
package healthstate

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const fileName = "health.json"

// State is the persisted record. Times are Unix seconds.
type State struct {
	// ServiceSince is when the current service period began.
	ServiceSince int64 `json:"serviceSince"`
	// Restarts counts process starts within the current period after the first.
	Restarts int `json:"restarts"`
	// LastSeen is the last time the worker recorded itself alive.
	LastSeen int64 `json:"lastSeen"`
}

// Tracker loads the record at start and keeps LastSeen fresh.
type Tracker struct {
	mu    sync.Mutex
	path  string // empty: in memory only
	state State
}

// Open starts a service record in dir. A record last seen within grace of now
// is continued with one more restart; an older, missing or unreadable one
// begins a new period at now. An empty dir keeps the record in memory, which
// is the behaviour of a worker without this package.
//
// The returned error is never fatal to the caller: the tracker is usable
// either way, and the error says why the record could not be read or kept.
func Open(dir string, grace time.Duration, now time.Time) (*Tracker, error) {
	t := &Tracker{state: State{ServiceSince: now.Unix(), LastSeen: now.Unix()}}
	if dir == "" {
		return t, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return t, fmt.Errorf("health state dir: %w", err)
	}
	t.path = filepath.Join(dir, fileName)
	var readErr error
	if raw, err := os.ReadFile(t.path); err == nil {
		var prev State
		if err := json.Unmarshal(raw, &prev); err != nil {
			readErr = fmt.Errorf("health state unreadable, starting a new period: %w", err)
		} else if prev.ServiceSince > 0 && prev.ServiceSince <= prev.LastSeen && prev.LastSeen <= now.Unix() &&
			now.Sub(time.Unix(prev.LastSeen, 0)) <= grace {
			t.state = State{ServiceSince: prev.ServiceSince, Restarts: prev.Restarts + 1, LastSeen: now.Unix()}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		readErr = fmt.Errorf("health state unreadable, starting a new period: %w", err)
	}
	if err := t.save(); err != nil {
		return t, err
	}
	return t, readErr
}

// Touch records the worker alive at now. Call it on every heartbeat.
func (t *Tracker) Touch(now time.Time) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if now.Unix() > t.state.LastSeen {
		t.state.LastSeen = now.Unix()
	}
	return t.save()
}

// Snapshot returns the current record.
func (t *Tracker) Snapshot() State {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state
}

// save writes the record through a temporary file and a rename, so a crash
// mid-write leaves the previous record, never half of one.
func (t *Tracker) save() error {
	if t.path == "" {
		return nil
	}
	raw, err := json.Marshal(t.state)
	if err != nil {
		return err
	}
	tmp := t.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return fmt.Errorf("write health state: %w", err)
	}
	if err := os.Rename(tmp, t.path); err != nil {
		return fmt.Errorf("write health state: %w", err)
	}
	return nil
}

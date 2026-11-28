// Package config holds the persisted sync configuration and the run-time knobs
// the web UI and CLI share.
//
// Changes to include/exclude rules and the delete-extra policy take effect on
// the next scan (requirement 8). The chunk-size policy and bandwidth settings
// can be changed between runs from the UI. The file is written atomically so a
// crash never leaves a half-written JSON that the next start cannot parse.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"tunnel-sync/internal/chunker"
)

// DeletePolicy decides what happens to a robot-local file that no longer
// exists on the hub.
type DeletePolicy string

const (
	// DeleteSafe removes only extras matched by DeletableGlobs (by default
	// nothing under the robot's editable work area is hard-coded, the caller
	// supplies the globs; the shipped default is "*.tmp").
	DeleteSafe DeletePolicy = "safe"
	// DeleteAll removes every extra file under the root.
	DeleteAll DeletePolicy = "all"
	// KeepAll leaves extras in place.
	KeepAll DeletePolicy = "keep"
)

// ChunkPolicy chooses a block size.
type ChunkPolicy struct {
	Auto bool   `json:"auto"` // pick from file size, see chunker.AutoFor
	Spec string `json:"spec"` // "cdc:8192" or "fixed:4096"; ignored when Auto
}

// Resolve returns the concrete chunker.Spec for a file of the given size.
func (p ChunkPolicy) Resolve(size int64) (chunker.Spec, error) {
	if p.Auto {
		return chunker.AutoFor(size), nil
	}
	s := strings.TrimSpace(p.Spec)
	switch s {
	case "", "auto":
		return chunker.AutoFor(size), nil
	}
	return chunker.Parse(s)
}

// Label renders the policy for the UI.
func (p ChunkPolicy) Label() string {
	if p.Auto || strings.TrimSpace(p.Spec) == "" || p.Spec == "auto" {
		return "auto"
	}
	return p.Spec
}

// Bandwidth is the simulated radio budget, in bytes per second.
type Bandwidth struct {
	UpBps   int64 `json:"up_bps"`
	DownBps int64 `json:"down_bps"`
	RTTms   int   `json:"rtt_ms"`
	Chunk   int64 `json:"chunk"`
}

// DefaultBandwidth mirrors simnet.DefaultBudget; duplicated here so config
// JSON can be read without importing simnet.
func DefaultBandwidth() Bandwidth {
	return Bandwidth{UpBps: 200 << 10, DownBps: 200 << 10, RTTms: 90, Chunk: 64 << 10}
}

// Faults drives the random network / source mutator used by the self-test.
type Faults struct {
	Enabled         bool  `json:"enabled"`
	OutageEverySec  int   `json:"outage_every_sec"`
	OutageMinMs     int   `json:"outage_min_ms"`
	OutageMaxMs     int   `json:"outage_max_ms"`
	PacketLossEvery int   `json:"packet_loss_every"` // 0 = never
	SourceEditEvery int   `json:"source_edit_every_sec"`
	Seed            int64 `json:"seed"`
}

// Config is the whole persisted configuration.
type Config struct {
	HubRoot      string       `json:"hub_root"`
	RobotsRoot   string       `json:"robots_root"`
	WorkDir      string       `json:"work_dir"`
	Chunk        ChunkPolicy  `json:"chunk"`
	Bandwidth    Bandwidth    `json:"bandwidth"`
	Includes     []string     `json:"includes"`
	Excludes     []string     `json:"excludes"`
	DeletePolicy DeletePolicy `json:"delete_policy"`
	// DeletableGlobs limits DeleteSafe to the paths it may remove.
	DeletableGlobs []string `json:"deletable_globs"`
	// ReuseGlobs selects robot-local files that may donate bytes to a new
	// file (requirement 5). Default: any file.
	ReuseGlobs   []string `json:"reuse_globs"`
	Robots       []string `json:"robots"`
	HTTPAddr     string   `json:"http_addr"`
	Faults       Faults   `json:"faults"`
	VerifyAfter  bool     `json:"verify_after"`
	QuickWeight  int      `json:"quick_weight"`  // bytes of block hints on the wire
	RequestBatch int      `json:"request_batch"` // ID requests per radio exchange
}

// Default returns a usable configuration pointing at the given roots.
func Default(hubRoot, robotsRoot, workDir string) *Config {
	return &Config{
		HubRoot:        hubRoot,
		RobotsRoot:     robotsRoot,
		WorkDir:        workDir,
		Chunk:          ChunkPolicy{Auto: true},
		Bandwidth:      DefaultBandwidth(),
		Includes:       []string{"*", "**/*"},
		Excludes:       defaultExcludes,
		DeletePolicy:   KeepAll,
		DeletableGlobs: []string{"*.tmp", "tmp/**/*", "*.partial"},
		ReuseGlobs:     []string{"*", "**/*"},
		Robots:         []string{},
		HTTPAddr:       "127.0.0.1:8787",
		VerifyAfter:    true,
		QuickWeight:    0,
		RequestBatch:   2048,
	}
}

var defaultExcludes = []string{
	".syncwork", ".syncwork/**/*", // the tool's own scratch space
	"*.synctmp", "*.synctmp/**/*", // staging files
}

// Load reads cfg from path, creating a default when it does not exist.
func Load(path, hubRoot, robotsRoot, workDir string) (*Config, error) {
	c := Default(hubRoot, robotsRoot, workDir)
	b, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if err := Save(path, c); err != nil {
			return nil, err
		}
		return c, nil
	}
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(c); err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	c.normalize()
	return c, nil
}

func (c *Config) normalize() {
	if c.HubRoot == "" || c.RobotsRoot == "" {
		// Caller fills these; Load's caller checks.
	}
	if c.Chunk.Spec == "" {
		c.Chunk.Auto = true
	}
	bw := c.Bandwidth
	if bw.UpBps <= 0 {
		bw.UpBps = DefaultBandwidth().UpBps
	}
	if bw.DownBps <= 0 {
		bw.DownBps = DefaultBandwidth().DownBps
	}
	if bw.RTTms <= 0 {
		bw.RTTms = DefaultBandwidth().RTTms
	}
	if bw.Chunk <= 0 {
		bw.Chunk = DefaultBandwidth().Chunk
	}
	c.Bandwidth = bw
	switch c.DeletePolicy {
	case DeleteSafe, DeleteAll, KeepAll:
	default:
		c.DeletePolicy = KeepAll
	}
	if c.QuickWeight < 0 || c.QuickWeight > 10 {
		c.QuickWeight = 0
	}
	if c.RequestBatch <= 0 {
		c.RequestBatch = 2048
	}
	if c.HTTPAddr == "" {
		c.HTTPAddr = "127.0.0.1:8787"
	}
}

// Save writes c atomically.
func Save(path string, c *Config) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return nil
}

// Store wraps Config with a mutex for concurrent UI access.
type Store struct {
	mu   sync.RWMutex
	path string
	c    *Config
}

// NewStore builds a store over an already-loaded config.
func NewStore(path string, c *Config) *Store { return &Store{path: path, c: c} }

// Snapshot returns a deep-enough copy for readers.
func (s *Store) Snapshot() Config {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := *s.c
	out.Includes = append([]string(nil), s.c.Includes...)
	out.Excludes = append([]string(nil), s.c.Excludes...)
	out.DeletableGlobs = append([]string(nil), s.c.DeletableGlobs...)
	out.ReuseGlobs = append([]string(nil), s.c.ReuseGlobs...)
	out.Robots = append([]string(nil), s.c.Robots...)
	return out
}

// Update applies fn to the live config and persists it. The next scan picks
// the new rules up (requirement 8).
func (s *Store) Update(fn func(*Config) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := fn(s.c); err != nil {
		return err
	}
	s.c.normalize()
	return Save(s.path, s.c)
}

// Path is the config file location.
func (s *Store) Path() string { return s.path }

package engine

import (
	"os"
	"path/filepath"
	"sync"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/plan"
	"tunnel-sync/internal/wildmatch"
)

// Config configures a Hub.
type Config struct {
	// Root is the hub directory that is the source of truth.
	Root string
	// WorkDir holds the hub's scratch space (chunk store, indexes, staged
	// proofs). Empty means a fresh temporary directory.
	WorkDir string
	// Spec / UseAuto select the chunking policy. UseAuto picks per file size
	// with chunker.AutoFor.
	Spec    chunker.Spec
	UseAuto bool
	// QuickWeight and IDWeight are retained for source compatibility with the
	// earlier fingerprint design and are unused by the plan model.
	QuickWeight int
	IDWeight    int
	// MinSize is the old minimum match size; unused by the plan ladder (which
	// always resolves down to its finest rung), kept for compatibility.
	MinSize int64
	// Excludes are wildmatch patterns for hub files/dirs to skip.
	Excludes []string
	// DeleteExtras removes robot files the hub no longer has.
	DeleteExtras bool
	// DeletableGlobs limits DeleteExtras to matching paths; empty means every
	// extra is deletable (the UI's "delete all" policy). With the UI's
	// "safe" policy it holds the globs the operator opted into.
	DeletableGlobs []string
	// Retries bounds retries per exchange on packet loss (default 4).
	Retries int
	// ChunkBatch is the maximum payload bytes per data Message (default 65536).
	ChunkBatch int64
	// ExtraTryGlob selects robot-local files that may donate bytes to a new
	// file. Default {"*", "**/*"}.
	ExtraTryGlob []string
	// PendingPath persists per-robot run progress. Empty means WorkDir/pending.gob.
	PendingPath string
	// Batch is the number of content IDs per plan exchange (default 2048).
	Batch int
	// MaxCandidates caps the number of donor files probed per resolve
	// (default 200).
	MaxCandidates int
}

// DefaultExtraTryGlob is the donor-file selector: any robot-local file.
func DefaultExtraTryGlob() []string { return []string{"*", "**/*"} }

// applyConfigDefaults fills zero fields in c and creates WorkDir.
func applyConfigDefaults(c *Config) error {
	if c.Root == "" {
		return errString("engine: hub root is required")
	}
	abs, err := filepath.Abs(c.Root)
	if err != nil {
		return err
	}
	c.Root = abs
	if st, err := os.Stat(c.Root); err != nil {
		return err
	} else if !st.IsDir() {
		return ErrNotDirectory
	}
	if c.WorkDir == "" {
		td, err := os.MkdirTemp("", "tunnel-sync-hub-")
		if err != nil {
			return err
		}
		c.WorkDir = td
	}
	absWork, err := filepath.Abs(c.WorkDir)
	if err != nil {
		return err
	}
	c.WorkDir = absWork
	for _, d := range []string{c.WorkDir, filepath.Join(c.WorkDir, "hubchunks"), filepath.Join(c.WorkDir, "stage")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	if c.Spec.Avg <= 0 && !c.UseAuto {
		c.UseAuto = true
	}
	if c.Retries == 0 {
		c.Retries = 4
	}
	if c.Retries < 0 {
		c.Retries = 0
	}
	if c.ChunkBatch <= 0 {
		c.ChunkBatch = 64 << 10
	}
	if len(c.ExtraTryGlob) == 0 {
		c.ExtraTryGlob = DefaultExtraTryGlob()
	}
	if c.PendingPath == "" {
		c.PendingPath = filepath.Join(c.WorkDir, "pending.gob")
	}
	if c.Batch <= 0 {
		c.Batch = plan.DefaultBatch
	}
	if c.MaxCandidates <= 0 {
		c.MaxCandidates = 200
	}
	return nil
}

// applyClientDefaults fills zero fields in c and creates WorkDir.
func applyClientDefaults(c *ClientConfig) error {
	if c.Root == "" {
		return errString("engine: client root is required")
	}
	abs, err := filepath.Abs(c.Root)
	if err != nil {
		return err
	}
	c.Root = abs
	if st, err := os.Stat(c.Root); err != nil {
		return err
	} else if !st.IsDir() {
		return ErrNotDirectory
	}
	if c.WorkDir == "" {
		td, err := os.MkdirTemp("", "tunnel-sync-robot-")
		if err != nil {
			return err
		}
		c.WorkDir = td
	}
	absWork, err := filepath.Abs(c.WorkDir)
	if err != nil {
		return err
	}
	c.WorkDir = absWork
	if c.Spec.Avg <= 0 && !c.UseAuto {
		c.UseAuto = true
	}
	return os.MkdirAll(c.WorkDir, 0o755)
}

// errString is a tiny error helper that avoids importing fmt at call sites
// that only build a constant message.
func errString(s string) error { return &simpleErr{s} }

type simpleErr struct{ s string }

func (e *simpleErr) Error() string { return e.s }

// globSet is a small struct wrapper so a nil set answers false without a
// method-value nil check at every call site.
type globSet struct{ set wildmatch.Set }

func newGlobSet(patterns []string) (*globSet, error) {
	s, err := compileGlobs(patterns)
	if err != nil {
		return nil, err
	}
	return &globSet{set: s}, nil
}

func (g *globSet) Match(p string) bool {
	if g == nil || len(g.set) == 0 {
		return false
	}
	return g.set.MatchesAny(p)
}

func (g *globSet) Strings() []string {
	if g == nil {
		return nil
	}
	return g.set.Strings()
}

// scratchNames are directory/file names that are never synced. The client
// additionally skips its WorkDir if it happens to live under Root.
var scratchNames = map[string]bool{
	".syncwork":   true,
	"hubchunks":   true,
	"robotchunks": true,
	"stage":       true,
}

func isScratchName(name string) bool {
	return scratchNames[name] || excludedDir(name) || excludedFile(name)
}

// isScratchDir reports whether dir (absolute) is one of the tool's
// directories: the work dir or anything beneath it, or a directory whose name
// is a known scratch name.
func isScratchDir(abs, work string) bool {
	if work != "" && (abs == filepath.Clean(work) || underBase(abs, work)) {
		return true
	}
	return isScratchName(filepath.Base(abs))
}

// muWriter guards a shared strings.Builder-like error list.
type errList struct {
	mu sync.Mutex
	v  []string
}

func (e *errList) Add(s string) {
	if s == "" {
		return
	}
	e.mu.Lock()
	e.v = append(e.v, s)
	e.mu.Unlock()
}

func (e *errList) Snapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.v...)
}

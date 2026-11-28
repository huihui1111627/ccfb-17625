package engine

import (
	"bytes"
	"encoding/gob"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"tunnel-sync/internal/plan"
)

// pendingFile records what a robot already holds for one target during an
// interrupted run. Done lists the new-byte ranges the robot acknowledged; the
// next run's Stage exchange is the authority and prunes these, so the list can
// only ever avoid re-sending, never cause a gap.
type pendingFile struct {
	SumHex      string      `json:"sum"`
	Size        int64       `json:"size"`
	Done        []plan.Span `json:"done"`
	ReusedBytes int64       `json:"reused_bytes"`
	Updated     int64       `json:"updated"`
}

// pendingRun is the per-robot map persisted to Config.PendingPath.
type pendingRun struct {
	Files map[string]pendingFile `json:"files"`
}

// pendingStore is the hub's crash-safe progress log. It is kept separate from
// the hub mutex so a slow fsync never blocks the UI reading reports.
type pendingStore struct {
	mu   sync.Mutex
	path string
	runs map[string]*pendingRun
}

func newPendingStore(path string) (*pendingStore, error) {
	ps := &pendingStore{path: path, runs: map[string]*pendingRun{}}
	if path == "" {
		return ps, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ps, nil
		}
		return nil, err
	}
	var runs map[string]*pendingRun
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&runs); err == nil && runs != nil {
		ps.runs = runs
	}
	return ps, nil
}

// get returns a copy of a robot's pending entry for a path.
func (p *pendingStore) get(robot, target string) (pendingFile, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.runs[robot]
	if r == nil || r.Files == nil {
		return pendingFile{}, false
	}
	f, ok := r.Files[target]
	if !ok {
		return pendingFile{}, false
	}
	f.Done = append([]plan.Span(nil), f.Done...)
	return f, true
}

// put records a file's progress and persists the whole store atomically.
func (p *pendingStore) put(robot, target string, f pendingFile) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.runs[robot]
	if r == nil {
		r = &pendingRun{Files: map[string]pendingFile{}}
		p.runs[robot] = r
	}
	if r.Files == nil {
		r.Files = map[string]pendingFile{}
	}
	f.Updated = time.Now().Unix()
	f.Done = append([]plan.Span(nil), f.Done...)
	r.Files[target] = f
	return p.flushLocked()
}

// reset drops a robot's progress for one target (called after a commit).
func (p *pendingStore) reset(robot, target string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r := p.runs[robot]; r != nil {
		delete(r.Files, target)
	}
	return p.flushLocked()
}

// dropRobot forgets everything for a robot.
func (p *pendingStore) dropRobot(robot string) {
	p.mu.Lock()
	delete(p.runs, robot)
	p.mu.Unlock()
}

func (p *pendingStore) flushLocked() error {
	if p.path == "" {
		return nil
	}
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(p.runs); err != nil {
		return err
	}
	return writeFileAtomic(p.path, b.Bytes())
}

// Load reads the pending state from disk (used by tests that reopen a hub).
func (h *Hub) Load() error {
	ps, err := newPendingStore(h.cfg.PendingPath)
	if err != nil {
		return err
	}
	h.pend = ps
	return nil
}

// PendingFiles returns the persisted progress for a robot, keyed by target.
func (h *Hub) PendingFiles(robot string) map[string]PendingProgress {
	h.pend.mu.Lock()
	defer h.pend.mu.Unlock()
	out := map[string]PendingProgress{}
	if r := h.pend.runs[robot]; r != nil {
		for target, f := range r.Files {
			out[target] = PendingProgress{
				Target:      target,
				SumHex:      f.SumHex,
				Size:        f.Size,
				Done:        append([]plan.Span(nil), f.Done...),
				ReusedBytes: f.ReusedBytes,
			}
		}
	}
	return out
}

// PendingProgress is a read-only view of one persisted partial transfer.
type PendingProgress struct {
	Target      string      `json:"target"`
	SumHex      string      `json:"sum"`
	Size        int64       `json:"size"`
	Done        []plan.Span `json:"done"`
	ReusedBytes int64       `json:"reused_bytes"`
}

// stagePath is the hub's proof-of-staging directory for a robot.
func (h *Hub) stageDir(robot string) string {
	return filepath.Join(h.cfg.WorkDir, "stage", sanitizeName(robot))
}

// sanitizeName makes a robot name safe as a directory element.
func sanitizeName(s string) string {
	if s == "" {
		return "_"
	}
	out := make([]rune, 0, len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			out = append(out, r)
		default:
			out = append(out, '_')
		}
	}
	return string(out)
}

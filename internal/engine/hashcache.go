package engine

import (
	"bytes"
	"encoding/gob"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// hashEntry caches one hub file's authoritative hash. Size and ModUnix are the
// identity of the version; when either changes the entry is stale.
type hashEntry struct {
	Size    int64    `json:"size"`
	ModUnix int64    `json:"mod_unix"`
	Sum     [32]byte `json:"-"`
}

// hashCache is a thread-safe (path -> hash) cache persisted in the hub work
// dir. It lets several robots' Sync passes in one round share one hash per hub
// file, and lets a restarted process avoid re-reading unchanged gigabytes.
type hashCache struct {
	mu     sync.RWMutex
	path   string
	files  map[string]hashEntry
	hits   atomic.Int64
	misses atomic.Int64
	dirty  atomic.Bool
}

// newHashCache loads the persisted cache from path (best effort: a corrupt or
// missing file means an empty cache).
func newHashCache(path string) *hashCache {
	hc := &hashCache{path: path, files: map[string]hashEntry{}}
	if path == "" {
		return hc
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return hc
	}
	var files map[string]hashEntry
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&files); err == nil && files != nil {
		hc.files = files
	}
	return hc
}

// lookup returns the cached sum when the entry's size and mtime match.
func (hc *hashCache) lookup(rel string, size, mtime int64) ([32]byte, bool) {
	hc.mu.RLock()
	e, ok := hc.files[rel]
	hc.mu.RUnlock()
	if !ok || e.Size != size || e.ModUnix != mtime {
		return [32]byte{}, false
	}
	hc.hits.Add(1)
	return e.Sum, true
}

// store records a hash for a file version.
func (hc *hashCache) store(rel string, size, mtime int64, sum [32]byte) {
	hc.mu.Lock()
	hc.files[rel] = hashEntry{Size: size, ModUnix: mtime, Sum: sum}
	hc.mu.Unlock()
	hc.misses.Add(1)
	hc.dirty.Store(true)
}

// Stats reports cache hits and misses since start.
func (hc *hashCache) Stats() (hits, misses int64) {
	return hc.hits.Load(), hc.misses.Load()
}

// flush persists the cache atomically when it changed.
func (hc *hashCache) flush() error {
	if hc.path == "" || !hc.dirty.Swap(false) {
		return nil
	}
	hc.mu.RLock()
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(hc.files)
	hc.mu.RUnlock()
	if err != nil {
		return err
	}
	return writeFileAtomic(hc.path, b.Bytes())
}

// HashCacheStats returns the hub hash-cache hits and misses.
func (h *Hub) HashCacheStats() (hits, misses int64) {
	if h.hashCache == nil {
		return 0, 0
	}
	return h.hashCache.Stats()
}

// FlushHashCache persists the hub hash cache now.
func (h *Hub) FlushHashCache() error {
	if h.hashCache == nil {
		return nil
	}
	return h.hashCache.flush()
}

// hashSourceStat hashes a hub file, reusing the cached sum when the file's
// size and mtime are unchanged.
func (h *Hub) hashSourceStat(rel string) ([32]byte, int64, error) {
	clean, err := cleanRel(rel)
	if err != nil {
		return [32]byte{}, 0, err
	}
	p := joinRel(h.cfg.Root, clean)
	info, err := os.Stat(p)
	if err != nil {
		return [32]byte{}, 0, err
	}
	mtime := info.ModTime().UnixNano()
	if h.hashCache != nil {
		if sum, ok := h.hashCache.lookup(rel, info.Size(), mtime); ok {
			return sum, info.Size(), nil
		}
	}
	f, err := os.Open(p)
	if err != nil {
		return [32]byte{}, 0, err
	}
	defer f.Close()
	sum, n, err := hashReader(f)
	if err != nil {
		return [32]byte{}, 0, err
	}
	if h.hashCache != nil {
		h.hashCache.store(rel, n, mtime, sum)
	}
	return sum, n, nil
}

// hashSource is the run's hash entry point; it uses the stats cache.
func (h *Hub) hashSource(rel string) ([32]byte, int64, error) {
	return h.hashSourceStat(rel)
}

// hubIndexPath is the persisted hub cache location.
func hubIndexPath(workDir string) string {
	return filepath.Join(workDir, "hub.idx")
}

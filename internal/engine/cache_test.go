package engine

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"tunnel-sync/internal/simnet"
)

// TestHashCacheNoReread checks a second Sync reuses the hub hash cache instead
// of reading every hub byte again.
func TestHashCacheNoReread(t *testing.T) {
	rng := rand.New(rand.NewPCG(31, 32))
	files := map[string][]byte{
		"a.bin": randBytes(rng, 200_000),
		"b.bin": randBytes(rng, 150_000),
	}
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, files)
	hub := newTestHub(t, hubRoot)
	robotRoot := t.TempDir()
	client := newTestClient(t, robotRoot)
	linkRobot(t, hub, client, "r1")

	if _, err := hub.Sync(context.Background(), "r1"); err != nil {
		t.Fatal(err)
	}
	h1, m1 := hub.HashCacheStats()
	if m1 == 0 {
		t.Fatalf("first run should hash (misses=%d)", m1)
	}

	// Second run: same files, same mtimes -> all hits, no misses.
	if _, err := hub.Sync(context.Background(), "r1"); err != nil {
		t.Fatal(err)
	}
	h2, m2 := hub.HashCacheStats()
	if m2 != m1 {
		t.Fatalf("second run re-hashed %d files (misses went %d -> %d)", m2-m1, m1, m2)
	}
	if h2 <= h1 {
		t.Fatalf("second run had no cache hits (hits %d -> %d)", h1, h2)
	}

	// Touch one file: only it is re-hashed.
	files["a.bin"] = append(files["a.bin"], '!')
	writeTree(t, hubRoot, map[string][]byte{"a.bin": files["a.bin"]})
	mt := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(filepath.Join(hubRoot, "a.bin"), mt, mt); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Sync(context.Background(), "r1"); err != nil {
		t.Fatal(err)
	}
	_, m3 := hub.HashCacheStats()
	if m3 != m2+1 {
		t.Fatalf("edited file should cause exactly one re-hash: %d -> %d", m2, m3)
	}
}

// TestHashCachePersists checks a fresh Hub over the same WorkDir reuses sums.
func TestHashCachePersists(t *testing.T) {
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, map[string][]byte{"a.bin": []byte("abcdefgh")})
	work := t.TempDir()
	h1, err := NewHub(Config{Root: hubRoot, WorkDir: work, UseAuto: true}, map[string]*simnet.Link{})
	if err != nil {
		t.Fatal(err)
	}
	sum1, n1, err := h1.hashSource("a.bin")
	if err != nil {
		t.Fatal(err)
	}
	if err := h1.FlushHashCache(); err != nil {
		t.Fatal(err)
	}

	h2, err := NewHub(Config{Root: hubRoot, WorkDir: work, UseAuto: true}, map[string]*simnet.Link{})
	if err != nil {
		t.Fatal(err)
	}
	sum2, n2, err := h2.hashSource("a.bin")
	if err != nil {
		t.Fatal(err)
	}
	if sum1 != sum2 || n1 != n2 {
		t.Fatalf("persisted cache gave %x/%d, want %x/%d", sum2, n2, sum1, n1)
	}
	if _, m := h2.HashCacheStats(); m != 0 {
		t.Fatalf("persisted cache missed (%d misses)", m)
	}
}

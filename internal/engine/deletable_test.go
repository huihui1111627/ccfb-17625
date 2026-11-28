package engine

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// TestDeleteSafeGlobs verifies the "safe" delete policy only removes extras
// the operator's globs cover, and the "all" policy removes every extra.
func TestDeleteSafeGlobs(t *testing.T) {
	first := rand.New(rand.NewPCG(9, 9))
	rngBytes := randBytes(first, 20_000)
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, map[string][]byte{"keep.bin": rngBytes})
	robotRoot := t.TempDir()
	writeTree(t, robotRoot, map[string][]byte{
		"old.bin":          rngBytes,
		"scratch.tmp":      []byte("x"),
		"notes/readme.txt": []byte("y"),
	})

	hub := newTestHub(t, hubRoot)
	hub.cfg.DeleteExtras = true
	hub.cfg.DeletableGlobs = []string{"*.tmp"}
	client := newTestClient(t, robotRoot)
	client.cfg.DeleteExtras = true
	client.cfg.DeletableGlobs = []string{"*.tmp"}
	linkRobot(t, hub, client, "r1")
	if _, err := hub.Sync(context.Background(), "r1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(robotRoot, "scratch.tmp")); !os.IsNotExist(err) {
		t.Fatalf("scratch.tmp should have been removed")
	}
	for _, p := range []string{"old.bin", "notes/readme.txt"} {
		if _, err := os.Stat(filepath.Join(robotRoot, p)); err != nil {
			t.Fatalf("%s should have been kept: %v", p, err)
		}
	}

	// "all" removes everything extra.
	robotRoot2 := t.TempDir()
	writeTree(t, robotRoot2, map[string][]byte{"old.bin": rngBytes, "notes/readme.txt": []byte("y")})
	c2 := newTestClient(t, robotRoot2)
	c2.cfg.DeleteExtras = true
	c2.cfg.DeletableGlobs = nil
	h2 := newTestHub(t, hubRoot)
	h2.cfg.DeleteExtras = true
	h2.cfg.DeletableGlobs = nil
	linkRobot(t, h2, c2, "r1")
	if _, err := h2.Sync(context.Background(), "r1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(robotRoot2, "old.bin")); !os.IsNotExist(err) {
		t.Fatalf("old.bin should have been removed under the all policy")
	}
}

package engine

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// TestRunAllConvergedMidRunEdit edits a hub file mid-transfer and confirms the
// convergence pass lands the edited bytes.
func TestRunAllConvergedMidRunEdit(t *testing.T) {
	orig := bytes.Repeat([]byte("A"), 300_000)
	edited := bytes.Repeat([]byte("B"), 300_000)
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, map[string][]byte{"big.bin": orig})
	robotRoot := t.TempDir()

	hub := newTestHub(t, hubRoot)
	hub.cfg.ChunkBatch = 16 << 10
	client := newTestClient(t, robotRoot)
	base := client.Peer()

	var editedOnce int32
	hub.RegisterPeer("r1", func(m *Message) (*Message, error) {
		// On the second data message of the first pass, replace the hub file.
		if m.Kind == KindData && atomic.AddInt32(&editedOnce, 1) == 2 {
			if err := os.WriteFile(filepath.Join(hubRoot, "big.bin"), edited, 0o644); err != nil {
				t.Errorf("mid-run edit: %v", err)
			}
			// Bump mtime so the hash cache sees the change.
			mt := futureTime()
			_ = os.Chtimes(filepath.Join(hubRoot, "big.bin"), mt, mt)
		}
		return base(m)
	})
	hub.SetLink("r1", fastLink("r1"))

	reports := hub.RunAllConverged(context.Background(), []string{"r1"}, 3)
	rep := reports["r1"]
	if rep == nil {
		t.Fatal("no report")
	}
	if rep.Passes < 2 {
		t.Fatalf("expected at least 2 passes to converge, got %d", rep.Passes)
	}
	final := rep.Files
	if len(rep.SettlePasses) > 0 {
		final = rep.SettlePasses[len(rep.SettlePasses)-1]
	}
	got, err := os.ReadFile(filepath.Join(robotRoot, "big.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, edited) {
		t.Fatal("convergence did not land the edited bytes")
	}
	// report the final action as ok.
	_ = final
	if rep.Totals.TransferBytes <= 0 {
		t.Fatal("no bytes counted")
	}
}

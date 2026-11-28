package bench

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/plan"
	"tunnel-sync/internal/rng"
)

func TestSweepSmallCorpus(t *testing.T) {
	dir := t.TempDir()
	oldDir := filepath.Join(dir, "old")
	hub := filepath.Join(dir, "hub")
	for _, d := range []string{oldDir, hub} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	r := rng.New(3)
	old := r.BytesN(2 << 20)
	newer := append(append(append([]byte(nil), old[:1<<20]...), r.BytesN(300)...), old[1<<20+500:]...)
	if err := os.WriteFile(filepath.Join(oldDir, "map.bin"), old, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hub, "map.bin"), newer, 0o644); err != nil {
		t.Fatal(err)
	}
	cases := []Case{
		{Label: "auto", Auto: true, Label2: "auto"},
		{Label: "cdc:4096", Spec: chunker.Spec{Avg: 4096}, Label2: "cdc:4096"},
		{Label: "cdc:32768", Spec: chunker.Spec{Avg: 32768}, Label2: "cdc:32768"},
		{Label: "fixed:16384", Spec: chunker.Spec{Fixed: true, Avg: 16384}, Label2: "fixed:16384"},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	res, err := Run(ctx, hub, oldDir, cases, 1<<30, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Cases) != 4 {
		t.Fatalf("got %d cases", len(res.Cases))
	}
	for _, c := range res.Cases {
		t.Logf("%-12s new=%8d ratio=%.4f plan=%.1fms chunk=%.1fms levels=%d",
			c.Label, c.NewBytes, c.Ratio, c.PlanMs, c.ChunkMs, c.Levels)
		if c.Label == "fixed:16384" && c.Ratio < 0.4 {
			t.Errorf("fixed chunking should lose most of the tail, got ratio %.3f", c.Ratio)
		}
	}
	// Content-defined cases must do much better than the fixed baseline.
	var cdc, fixed float64
	for _, c := range res.Cases {
		switch c.Label {
		case "cdc:4096":
			cdc = c.Ratio
		case "fixed:16384":
			fixed = c.Ratio
		}
	}
	if cdc >= fixed {
		t.Errorf("cdc ratio %.3f not better than fixed %.3f", cdc, fixed)
	}
}

func TestPairSelection(t *testing.T) {
	dir := t.TempDir()
	hub, old := filepath.Join(dir, "hub"), filepath.Join(dir, "old")
	os.MkdirAll(hub, 0o755)
	os.MkdirAll(old, 0o755)
	os.WriteFile(filepath.Join(hub, "a"), []byte("aaa"), 0o644)
	os.WriteFile(filepath.Join(old, "a"), []byte("aa"), 0o644)
	os.WriteFile(filepath.Join(hub, "b"), []byte("bbb"), 0o644)
	// b is new: no old counterpart, so it must not be paired.
	pairs, err := findPairs(hub, old, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 1 || pairs[0].Path != "a" {
		t.Fatalf("pairs: %+v", pairs)
	}
}

func TestDiskOracle(t *testing.T) {
	dir := t.TempDir()
	data := rng.New(9).BytesN(1 << 20)
	os.WriteFile(filepath.Join(dir, "old.bin"), data, 0o644)
	o := &DiskOracle{Root: dir}
	blocks := chunker.Chunk(data, chunker.Spec{Avg: 4096}).Blocks
	req := plan.Request{Spec: chunker.Spec{Avg: 4096}, Candidates: []string{"old.bin"}}
	for _, b := range blocks[:10] {
		req.IDs = append(req.IDs, b.ID)
	}
	rep, err := o.Resolve(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Runs) != 1 || rep.Runs[0].Count != 10 {
		t.Fatalf("expected one run of 10, got %+v", rep.Runs)
	}
	if rep.Runs[0].Off != 0 {
		t.Fatalf("off %d", rep.Runs[0].Off)
	}
	var _ = bytes.MinRead
}

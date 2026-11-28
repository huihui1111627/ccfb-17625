package selftest

import (
	"os"
	"path/filepath"
	"testing"

	"tunnel-sync/internal/rng"
)

func TestCompareTreeFindsDifferences(t *testing.T) {
	base := t.TempDir()
	hub := filepath.Join(base, "hub")
	robots := filepath.Join(base, "robots")
	os.MkdirAll(filepath.Join(hub, "maps"), 0o755)
	os.MkdirAll(filepath.Join(robots, "r1", "maps"), 0o755)
	os.MkdirAll(filepath.Join(robots, "r2", "maps"), 0o755)
	good := rng.New(1).BytesN(1000)
	bad := rng.New(2).BytesN(1000)
	os.WriteFile(filepath.Join(hub, "maps", "a.pcd"), good, 0o644)
	os.WriteFile(filepath.Join(hub, "maps", "b.pcd"), good, 0o644)
	os.WriteFile(filepath.Join(robots, "r1", "maps", "a.pcd"), good, 0o644)
	os.WriteFile(filepath.Join(robots, "r1", "maps", "b.pcd"), bad, 0o644)
	os.WriteFile(filepath.Join(robots, "r1", "top.editable"), []byte("x"), 0o644)
	os.WriteFile(filepath.Join(robots, "r2", "maps", "a.pcd"), good, 0o644)
	os.WriteFile(filepath.Join(robots, "r2", "orphan.tmp"), []byte("y"), 0o644)

	keep := func(robot, rel string) bool { return rel == "top.editable" }
	mm, err := CompareTree(hub, robots, []string{"r1", "r2"}, keep)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, m := range mm {
		kinds = append(kinds, m.Robot+" "+m.Path+" "+m.What)
	}
	want := map[string]bool{
		"r1 maps/b.pcd content differs":     true,
		"r2 maps/b.pcd missing on robot":    true,
		"r2 orphan.tmp extra file on robot": true,
	}
	if len(kinds) != len(want) {
		t.Fatalf("got %d mismatches, want %d: %v", len(kinds), len(want), kinds)
	}
	for _, k := range kinds {
		if !want[k] {
			t.Errorf("unexpected mismatch %q", k)
		}
	}
}

func TestCompareTreeClean(t *testing.T) {
	base := t.TempDir()
	hub := filepath.Join(base, "hub")
	robots := filepath.Join(base, "robots")
	data := rng.New(3).BytesN(4 << 10)
	for _, d := range []string{
		filepath.Join(hub, "deep", "dir"),
		filepath.Join(robots, "r1", "deep", "dir"),
		filepath.Join(robots, "r2", "deep", "dir"),
	} {
		os.MkdirAll(d, 0o755)
	}
	for _, root := range []string{hub, filepath.Join(robots, "r1"), filepath.Join(robots, "r2")} {
		os.WriteFile(filepath.Join(root, "deep", "dir", "same.bin"), data, 0o644)
	}
	mm, err := CompareTree(hub, robots, []string{"r1", "r2"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(mm) != 0 {
		t.Fatalf("expected no mismatches, got %v", mm)
	}
}

package engine

import (
	"os"
	"path/filepath"
	"testing"
)

// TestScanSkipsScratch ensures work dirs and staging names never appear in a
// scan, on either side.
func TestScanSkipsScratch(t *testing.T) {
	root := t.TempDir()
	writeTree(t, root, map[string][]byte{
		"a.txt":              []byte("a"),
		"sub/b.txt":          []byte("b"),
		".syncwork/junk":     []byte("junk"),
		"x.synctmp":          []byte("tmp"),
		"hubchunks/deadbeef": []byte("chunk"),
	})
	hub := newTestHub(t, root)
	files, err := hub.Scan()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"a.txt": true, "sub/b.txt": true}
	for _, f := range files {
		if !want[f.Path] {
			t.Fatalf("scan leaked scratch file %q", f.Path)
		}
		delete(want, f.Path)
	}
	if len(want) != 0 {
		t.Fatalf("scan missed %v", want)
	}

	// Client scan with WorkDir inside Root must skip the work dir.
	work := filepath.Join(root, "robotwork")
	os.MkdirAll(filepath.Join(work, "stage"), 0o755)
	os.WriteFile(filepath.Join(work, "stage", "x.part"), []byte("x"), 0o644)
	c, err := NewClient(ClientConfig{Root: root, WorkDir: work, UseAuto: true})
	if err != nil {
		t.Fatal(err)
	}
	lf, err := c.Scan()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range lf {
		if f.Path == "robotwork/stage/x.part" {
			t.Fatalf("client scan leaked work dir file %q", f.Path)
		}
	}
}

// TestExcludes checks wildmatch excludes are honored on the hub.
func TestExcludes(t *testing.T) {
	root := t.TempDir()
	writeTree(t, root, map[string][]byte{
		"keep/map.pcd":   []byte("keep"),
		"logs/today.log": []byte("log"),
		"tmp/x.tmp":      []byte("tmp"),
	})
	h, err := NewHub(Config{Root: root, WorkDir: t.TempDir(), UseAuto: true, Excludes: []string{"*.log", "tmp"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	files, err := h.Scan()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, f := range files {
		got[f.Path] = true
	}
	if !got["keep/map.pcd"] {
		t.Fatalf("scan missed keep/map.pcd: %v", got)
	}
	if got["logs/today.log"] || got["tmp/x.tmp"] {
		t.Fatalf("scan honored excludes badly: %v", got)
	}
}

// TestBadPathRejected checks the wire path guard.
func TestBadPathRejected(t *testing.T) {
	for _, bad := range []string{"../x", "/etc/passwd", "a/../../b", "", "./a", "a//b"} {
		if _, err := cleanRel(bad); err == nil {
			t.Fatalf("cleanRel(%q) accepted", bad)
		}
	}
	for _, ok := range []string{"a", "a/b", "a/b/c.txt", "a.b/c"} {
		if _, err := cleanRel(ok); err != nil {
			t.Fatalf("cleanRel(%q) rejected: %v", ok, err)
		}
	}
}

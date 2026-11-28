package engine

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestPlanDiff checks the compare-only mode reports differences without
// sending file data, and its diff bytes match a real transfer's new bytes.
func TestPlanDiff(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 9))
	shared := randBytes(rng, 200_000)
	files := map[string][]byte{
		"a.bin": shared,
		"b.bin": append(append([]byte{}, shared[:100_000]...), randBytes(rng, 100_000)...),
		"c.bin": randBytes(rng, 50_000),
	}
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, files)
	robotRoot := t.TempDir()
	// Robot already has a.bin and a stale c.bin; b.bin is absent.
	writeTree(t, robotRoot, map[string][]byte{
		"a.bin": shared,
		"c.bin": randBytes(rng, 50_000),
	})

	hub := newTestHub(t, hubRoot)
	client := newTestClient(t, robotRoot)
	linkRobot(t, hub, client, "r1")

	d, err := hub.PlanDiff(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	byPath := map[string]DiffReport{}
	for _, f := range d.Files {
		byPath[f.Path] = f
	}
	if !byPath["a.bin"].Same {
		t.Fatalf("a.bin should be Same: %+v", byPath["a.bin"])
	}
	if byPath["c.bin"].Same {
		t.Fatalf("c.bin should differ: %+v", byPath["c.bin"])
	}
	if byPath["b.bin"].Same || byPath["b.bin"].Exists {
		t.Fatalf("b.bin should be new: %+v", byPath["b.bin"])
	}
	// b.bin shares its first 100 KB with a.bin on the robot.
	if byPath["b.bin"].ReusedBytes < 90_000 {
		t.Fatalf("b.bin reuse too low: %+v", byPath["b.bin"])
	}
	if d.Totals.Same != 1 {
		t.Fatalf("totals same=%d", d.Totals.Same)
	}

	// The real transfer's new bytes for b.bin should match the diff estimate.
	rep, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range rep.Files {
		if f.Path == "b.bin" {
			if f.NewBytes != byPath["b.bin"].DiffBytes {
				t.Fatalf("diff estimated %d new bytes, transfer used %d", byPath["b.bin"].DiffBytes, f.NewBytes)
			}
		}
	}
}

// TestDeleteExtras checks extras are removed only when configured.
func TestDeleteExtras(t *testing.T) {
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, map[string][]byte{"keep.txt": []byte("keep")})
	robotRoot := t.TempDir()
	writeTree(t, robotRoot, map[string][]byte{
		"keep.txt":  []byte("keep"),
		"extra.txt": []byte("extra"),
	})
	hub := newTestHub(t, hubRoot)
	hub.cfg.DeleteExtras = true
	client, err := NewClient(ClientConfig{Root: robotRoot, WorkDir: t.TempDir(), UseAuto: true, DeleteExtras: true})
	if err != nil {
		t.Fatal(err)
	}
	linkRobot(t, hub, client, "r1")

	rep, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(robotRoot, "extra.txt")); !os.IsNotExist(err) {
		t.Fatalf("extra.txt should be removed, stat err=%v", err)
	}
	found := false
	for _, f := range rep.Files {
		if f.Path == "extra.txt" && f.Action == ActionRemoved {
			found = true
		}
	}
	if !found {
		t.Fatalf("report has no removal for extra.txt: %+v", rep.Files)
	}

	// With deletion off on the client, nothing is removed.
	hub2 := newTestHub(t, hubRoot)
	hub2.cfg.DeleteExtras = true
	robot2 := t.TempDir()
	writeTree(t, robot2, map[string][]byte{"keep.txt": []byte("keep"), "extra.txt": []byte("extra")})
	client2 := newTestClient(t, robot2) // DeleteExtras false
	linkRobot(t, hub2, client2, "r1")
	if _, err := hub2.Sync(context.Background(), "r1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(robot2, "extra.txt")); err != nil {
		t.Fatalf("extra.txt wrongly removed with client policy off: %v", err)
	}
}

// TestPacketLossRetry checks the retry policy survives injected loss.
func TestPacketLossRetry(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 3))
	files := map[string][]byte{"a.bin": randBytes(rng, 80_000), "b.bin": randBytes(rng, 20_000)}
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, files)
	robotRoot := t.TempDir()
	hub := newTestHub(t, hubRoot)
	hub.cfg.Retries = 6
	hub.cfg.ChunkBatch = 8 << 10
	client := newTestClient(t, robotRoot)
	link := linkRobot(t, hub, client, "r1")
	link.LostAfter(3) // drop one message in three

	rep, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatalf("Sync under loss: %v (%v)", err, rep.Errors)
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(robotRoot, filepath.FromSlash(name)))
		if err != nil || string(got) != string(want) {
			t.Fatalf("%s wrong after lossy sync: %v", name, err)
		}
	}
	var lost int
	for _, f := range rep.Files {
		lost += f.PacketsLost
	}
	if lost == 0 {
		t.Fatal("expected packet loss to be counted")
	}
	st := link.Stats()
	if st.Lost == 0 {
		t.Fatal("link reports no losses")
	}
}

// TestConcurrentRobots runs several robots at once to exercise locking.
func TestConcurrentRobots(t *testing.T) {
	rng := rand.New(rand.NewPCG(8, 8))
	files := map[string][]byte{"x.bin": randBytes(rng, 150_000), "y.bin": randBytes(rng, 40_000)}
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, files)
	hub := newTestHub(t, hubRoot)

	robots := []string{"r1", "r2", "r3", "r4"}
	roots := map[string]string{}
	for _, r := range robots {
		root := t.TempDir()
		roots[r] = root
		c := newTestClient(t, root)
		linkRobot(t, hub, c, r)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	reports := hub.RunAll(ctx, robots)
	if len(reports) != len(robots) {
		t.Fatalf("got %d reports", len(reports))
	}
	for _, r := range robots {
		rep := reports[r]
		if rep == nil {
			t.Fatalf("no report for %s", r)
		}
		for name, want := range files {
			got, err := os.ReadFile(filepath.Join(roots[r], name))
			if err != nil || string(got) != string(want) {
				t.Fatalf("%s/%s wrong: %v", r, name, err)
			}
		}
	}
	tot := hub.RunTotals()
	if tot.TransferBytes <= 0 || tot.FilesChanged != len(robots)*len(files) {
		t.Fatalf("totals wrong: %+v", tot)
	}
}

// TestPauseResume checks a paused run leaves files skipped and a later run
// finishes them.
func TestPauseResume(t *testing.T) {
	rng := rand.New(rand.NewPCG(4, 4))
	files := map[string][]byte{"a.bin": randBytes(rng, 30_000), "b.bin": randBytes(rng, 30_000)}
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, files)
	robotRoot := t.TempDir()
	hub := newTestHub(t, hubRoot)
	client := newTestClient(t, robotRoot)
	linkRobot(t, hub, client, "r1")

	hub.Pause()
	rep, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatalf("paused Sync fresh: %v", err)
	}
	if rep.Totals.FilesChanged != 0 {
		t.Fatalf("paused run changed files: %+v", rep.Totals)
	}
	hub.Resume()
	rep2, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range rep2.Files {
		if f.Status != StatusOK || (f.Action != ActionUpdated && f.Action != ActionRestored) {
			t.Fatalf("resume left %s as %s/%s: %s", f.Path, f.Action, f.Status, f.Err)
		}
	}
}

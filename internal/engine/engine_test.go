package engine

import (
	"bytes"
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/hashid"
	"tunnel-sync/internal/plan"
	"tunnel-sync/internal/simnet"
)

// TestManifestInsertionReuse is the original BuildManifest acceptance test
// re-expressed for the plan model: an edit in the middle of a 1 MiB file with
// 16 KiB content-defined blocks must still reuse at least 90% of the file.
func TestManifestInsertionReuse(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 12))
	base := make([]byte, 1<<20)
	fill(rng, base)

	// Insert 100 bytes near the middle, shifting the tail.
	edited := make([]byte, 0, len(base)+100)
	edited = append(edited, base[:512<<10]...)
	edited = append(edited, bytes.Repeat([]byte{0xA5}, 100)...)
	edited = append(edited, base[512<<10:]...)

	root := t.TempDir()
	writeTree(t, root, map[string][]byte{"old.pcd": base})
	writeTree(t, root, map[string][]byte{"new.pcd": edited})

	hub := newTestHub(t, root)
	robotRoot := t.TempDir()
	writeTree(t, robotRoot, map[string][]byte{"old.pcd": base})
	client := newTestClient(t, robotRoot)
	link := linkRobot(t, hub, client, "r1")

	f, err := os.Open(filepath.Join(root, "new.pcd"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	inv, _, _, _, err := hub.fetchInventory(context.Background(), "r1", link, hub.peers["r1"])
	if err != nil {
		t.Fatal(err)
	}
	byPath := map[string]*FileIndex{}
	for i := range inv.Files {
		byPath[inv.Files[i].Path] = &inv.Files[i]
	}
	src := sourceEntry{rel: "new.pcd", size: int64(len(edited)), sum: hashid.SumFile(edited)}
	fp := hub.planFile(context.Background(), "r1", link, hub.peers["r1"], src, byPath, hub.candidateSnapshot([]sourceEntry{src}, inv))
	if fp.err != "" {
		t.Fatalf("plan: %s", fp.err)
	}
	reuse := fp.plan.Stats.ReusedBytes
	total := int64(len(edited))
	if reuse*100/total < 90 {
		t.Fatalf("reuse too low: %d of %d (%.1f%%), pieces=%d", reuse, total, float64(reuse)*100/float64(total), len(fp.plan.Pieces))
	}

	// Verify the reuse pieces really point into the donor file and the bytes
	// match, so the plan is not just optimistic.
	donor, err := os.ReadFile(filepath.Join(robotRoot, "old.pcd"))
	if err != nil {
		t.Fatal(err)
	}
	for _, pc := range fp.plan.Pieces {
		if pc.Kind != plan.Reuse {
			continue
		}
		if pc.SrcPath != "old.pcd" {
			t.Fatalf("reuse piece sourced from %q, want old.pcd", pc.SrcPath)
		}
		got := donor[pc.SrcOff : pc.SrcOff+pc.Len]
		want := edited[pc.Start : pc.Start+pc.Len]
		if !bytes.Equal(got, want) {
			t.Fatalf("reuse piece at new %d (old %d) does not match", pc.Start, pc.SrcOff)
		}
	}
}

// TestRoundTripSmall verifies a full hub -> client sync reproduces every file
// byte-for-byte, including a second run that is all up-to-date.
func TestRoundTripSmall(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 7))
	files := map[string][]byte{
		"maps/a.pcd":    randBytes(rng, 300_000),
		"maps/b.pcd":    randBytes(rng, 120_000),
		"models/x.bin":  randBytes(rng, 5_000),
		"config/c.json": []byte(`{"hello":"world"}`),
		"empty.dat":     {},
	}
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, files)
	robotRoot := t.TempDir()

	hub := newTestHub(t, hubRoot)
	client := newTestClient(t, robotRoot)
	linkRobot(t, hub, client, "r1")

	rep, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatalf("Sync: %v (report errors: %v)", err, rep.Errors)
	}
	if len(rep.Files) != len(files) {
		t.Fatalf("report has %d files, want %d: %+v", len(rep.Files), len(files), rep.Files)
	}
	for name, want := range files {
		got, rerr := os.ReadFile(filepath.Join(robotRoot, filepath.FromSlash(name)))
		if rerr != nil {
			t.Fatalf("%s not installed: %v", name, rerr)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s differs after sync (%d vs %d bytes)", name, len(got), len(want))
		}
	}
	for _, f := range rep.Files {
		if f.Status != StatusOK {
			t.Fatalf("%s status %s: %s", f.Path, f.Status, f.Err)
		}
	}
	if rep.Totals.TransferBytes <= 0 {
		t.Fatalf("expected nonzero transfer bytes")
	}
	// Segments must tile each file.
	for _, f := range rep.Files {
		assertTiled(t, f)
	}

	// The report's transfer bytes must equal what the radio actually charged
	// in both directions: every request and reply, retransmissions included.
	stats := linkStats(t, hub, "r1")
	if got := stats.Down + stats.Up; got != rep.Totals.TransferBytes {
		t.Fatalf("link carried %d bytes (down %d + up %d) but report claims %d",
			got, stats.Down, stats.Up, rep.Totals.TransferBytes)
	}

	// Second run: everything up-to-date, zero file bytes.
	rep2, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatalf("second Sync: %v", err)
	}
	for _, f := range rep2.Files {
		if f.Action != ActionUpToDate {
			t.Fatalf("%s action %s on unchanged run (err %s)", f.Path, f.Action, f.Err)
		}
		if f.DataBytes != 0 {
			t.Fatalf("%s sent %d data bytes on an unchanged run", f.Path, f.DataBytes)
		}
	}
	if rep2.Totals.FullBytes != 0 {
		t.Fatalf("unchanged run reports %d full bytes", rep2.Totals.FullBytes)
	}
}

// TestRoundTripRenameReuse checks requirement 5: a file renamed on the hub and
// slightly edited on the robot reuses the old file's bytes rather than
// resending them.
func TestRoundTripRenameReuse(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 1))
	base := randBytes(rng, 800_000)
	// Day 2: same content, new name on the hub.
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, map[string][]byte{"new/renamed.pcd": base})
	// Robot has the old name.
	robotRoot := t.TempDir()
	writeTree(t, robotRoot, map[string][]byte{"old/original.pcd": base})

	hub := newTestHub(t, hubRoot)
	client := newTestClient(t, robotRoot)
	linkRobot(t, hub, client, "r1")

	rep, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	var fr FileReport
	for _, f := range rep.Files {
		if f.Path == "new/renamed.pcd" {
			fr = f
		}
	}
	if fr.Path == "" {
		t.Fatalf("missing report for renamed file: %+v", rep.Files)
	}
	if fr.ReusedBytes*100/fr.AfterSize < 95 {
		t.Fatalf("reuse too low on rename: %d of %d", fr.ReusedBytes, fr.AfterSize)
	}
	if fr.DataBytes > fr.AfterSize/10 {
		t.Fatalf("rename sent %d data bytes for %d-byte file (reuse %d)", fr.DataBytes, fr.AfterSize, fr.ReusedBytes)
	}
	got, err := os.ReadFile(filepath.Join(robotRoot, "new", "renamed.pcd"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, base) {
		t.Fatal("renamed file bytes differ")
	}
	// An exec segment should point at the donor file.
	foundExec := false
	for _, s := range fr.Segments {
		if s.Kind == SegExec && s.SourceFile == "old/original.pcd" {
			foundExec = true
		}
	}
	if !foundExec {
		t.Fatalf("no exec segment referencing the donor: %+v", fr.Segments)
	}
}

// TestInterruptedResume verifies a disconnect does not resend delivered bytes.
func TestInterruptedResume(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 5))
	data := randBytes(rng, 400_000)
	hubRoot := t.TempDir()
	writeTree(t, hubRoot, map[string][]byte{"big.bin": data})
	robotRoot := t.TempDir()

	hub := newTestHub(t, hubRoot)
	hub.cfg.ChunkBatch = 32 << 10 // several batches so an interruption is mid-file
	client := newTestClient(t, robotRoot)

	// Wrap the peer so the first run is cut off deterministically after the
	// third data batch: the link is suspended and the context cancelled, which
	// is exactly what a disconnect does to the hub.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	base := client.Peer()
	var dataMsgs int32
	hub.RegisterPeer("r1", func(m *Message) (*Message, error) {
		if m.Kind == KindData && atomic.AddInt32(&dataMsgs, 1) == 3 {
			hub.Link("r1").Suspend()
			cancel()
		}
		return base(m)
	})
	link := fastLink("r1")
	hub.SetLink("r1", link)
	_, _ = hub.Sync(ctx, "r1")

	if len(hub.PendingFiles("r1")["big.bin"].Done) == 0 {
		t.Fatalf("no delivered ranges recorded after interruption")
	}
	// The client is the authority on what is on disk: sum the ranges it
	// received before the interruption.
	var deliveredBytes int64
	for _, s := range client.ReceivedRanges("big.bin") {
		deliveredBytes += s.Len
	}
	if deliveredBytes == 0 || deliveredBytes >= int64(len(data)) {
		t.Fatalf("interruption delivered %d of %d bytes", deliveredBytes, len(data))
	}
	// The staged file must survive the interruption.
	if _, err := os.Stat(filepath.Join(client.WorkDir(), "stage")); err != nil {
		t.Fatalf("stage dir missing: %v", err)
	}
	link.Resume()

	// Resume: the exact bytes already delivered must not be sent again.
	rep, err := hub.Sync(context.Background(), "r1")
	if err != nil {
		t.Fatalf("resume Sync: %v", err)
	}
	var fr FileReport
	for _, f := range rep.Files {
		if f.Path == "big.bin" {
			fr = f
		}
	}
	if fr.Status != StatusOK {
		t.Fatalf("resume failed: %+v", fr)
	}
	if want := int64(len(data)) - deliveredBytes; fr.DataBytes != want {
		t.Fatalf("resume sent %d data bytes, want %d (delivered before %d of %d)",
			fr.DataBytes, want, deliveredBytes, len(data))
	}
	got, _ := os.ReadFile(filepath.Join(robotRoot, "big.bin"))
	if !bytes.Equal(got, data) {
		t.Fatal("resumed file bytes differ")
	}
}

// TestWireSizes asserts the compact encoding stays lean: a resolve request is
// exactly its header plus 8 bytes per exact content ID, and a reply with one
// run is a handful of bytes.
func TestWireSizes(t *testing.T) {
	const n = 2048
	ids := make([]hashid.ID, n)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range ids {
		ids[i] = hashid.ID(rng.Uint64())
	}
	cands := []string{"maps/a.pcd", "maps/b.pcd", "old/model.bin"}
	req := &Message{Kind: KindResolve, Resolve: &plan.Request{Level: 1, Spec: chunkerSpec(), Candidates: cands, IDs: ids}}
	b, err := encodeMessage(req, cands)
	if err != nil {
		t.Fatal(err)
	}
	// 1 tag + varint level/spec + candidate table + count + 8 bytes/id.
	// The hard ceiling is 8*n plus a small header; that is the theoretical
	// floor for exact 64-bit identities.
	headerBudget := 1 + 64 + len(cands)*16 + 4
	if len(b) > headerBudget+8*n {
		t.Fatalf("resolve request %d bytes, want <= %d", len(b), headerBudget+8*n)
	}
	t.Logf("resolve request with %d ids: %d bytes (%d header)", n, len(b), len(b)-8*n)

	// Round-trip the request.
	back, err := decodeMessage(b, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(back.Resolve.IDs) != n || back.Resolve.IDs[n-1] != ids[n-1] {
		t.Fatal("resolve request did not round-trip")
	}
	if back.Resolve.Candidates[len(cands)-1] != cands[len(cands)-1] {
		t.Fatal("candidate list did not round-trip")
	}

	rep := &Message{Kind: KindResolve, Runs: &plan.Reply{Runs: []plan.Run{{Index: 5, Count: 3, Src: "maps/b.pcd", Off: 4096}}}}
	rb, err := encodeMessage(rep, cands)
	if err != nil {
		t.Fatal(err)
	}
	if len(rb) > 16 {
		t.Fatalf("resolve reply %d bytes, want <= 16", len(rb))
	}
	t.Logf("resolve reply with one run: %d bytes", len(rb))
	back, err = decodeMessage(rb, cands)
	if err != nil {
		t.Fatal(err)
	}
	if len(back.Runs.Runs) != 1 || back.Runs.Runs[0].Src != "maps/b.pcd" || back.Runs.Runs[0].Off != 4096 {
		t.Fatalf("resolve reply did not round-trip: %+v", back.Runs)
	}
}

// TestSegmentsTile asserts Segment lists tile each file exactly once.
func assertTiled(t *testing.T, f FileReport) {
	t.Helper()
	if f.Status != StatusOK {
		return
	}
	var cursor int64
	for _, s := range f.Segments {
		if s.Start != cursor {
			t.Fatalf("%s segments do not tile: gap/overlap at %d (segment starts %d)", f.Path, cursor, s.Start)
		}
		if s.End <= s.Start {
			t.Fatalf("%s empty segment %+v", f.Path, s)
		}
		cursor = s.End
	}
	if cursor != f.AfterSize {
		t.Fatalf("%s segments cover %d of %d", f.Path, cursor, f.AfterSize)
	}
}

func randBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	fill(rng, b)
	return b
}

func fill(rng *rand.Rand, b []byte) {
	for i := 0; i < len(b); i += 8 {
		v := rng.Uint64()
		for j := 0; j < 8 && i+j < len(b); j++ {
			b[i+j] = byte(v >> (8 * j))
		}
	}
}

func chunkerSpec() chunker.Spec { return chunker.Spec{Avg: 4096} }

// linkStats returns the link's cumulative counters.
func linkStats(t *testing.T, h *Hub, robot string) simnet.Stats {
	t.Helper()
	l := h.Link(robot)
	if l == nil {
		t.Fatalf("no link for %s", robot)
	}
	return l.Stats()
}

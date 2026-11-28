package plan

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/hashid"
	"tunnel-sync/internal/rng"
)

// fileOracle answers identity queries out of one in-memory "old file" chunked
// at whatever spec the requester asks for. It is exact: an ID is present only
// if the bytes are.
type fileOracle struct {
	name string
	data []byte
}

func (o *fileOracle) Resolve(_ context.Context, req Request) (Reply, error) {
	var blocks []chunker.Block
	for _, b := range chunker.Chunk(o.data, req.Spec).Blocks {
		blocks = append(blocks, b)
	}
	byID := make(map[hashid.ID][]int, len(blocks))
	for i, b := range blocks {
		byID[b.ID] = append(byID[b.ID], i)
	}
	var runs []Run
	for i := 0; i < len(req.IDs); {
		if idxs, ok := byID[req.IDs[i]]; ok && len(idxs) > 0 {
			// Prefer a position that lets the run continue.
			best, have := -1, 0
			for _, j := range idxs {
				n := 0
				for i+n < len(req.IDs) && j+n < len(blocks) &&
					blocks[j+n].ID == req.IDs[i+n] {
					n++
				}
				if n > have {
					best, have = j, n
				}
			}
			if best >= 0 {
				runs = append(runs, Run{Index: uint32(i), Count: uint32(have), Src: o.name, Off: blocks[best].Off})
				i += have
				continue
			}
		}
		i++
	}
	return Reply{Runs: runs}, nil
}

func TestInsertOnlyNearbyBytesSent(t *testing.T) {
	old := rng.New(1).BytesN(4 << 20)
	for _, spec := range []chunker.Spec{{Avg: 8192}, {Avg: 16384}, {Avg: 32768}} {
		newer := append(append(append([]byte(nil), old[:1<<20]...), rng.New(2).BytesN(100)...), old[1<<20:]...)
		orc := &fileOracle{name: "map.pcd", data: old}
		p, err := Build(context.Background(), bytes.NewReader(newer), int64(len(newer)), "map.pcd", []string{"map.pcd"}, Options{Main: spec}, orc)
		if err != nil {
			t.Fatal(err)
		}
		if p.NewBytes() > 3*spec.Avg+4096 {
			t.Errorf("spec %s: inserted 100 bytes but must send %d bytes", spec, p.NewBytes())
		}
		reuse := 0.0
		if p.Size > 0 {
			reuse = float64(p.ReusedBytes()) / float64(p.Size)
		}
		t.Logf("spec %v: reused %.2f%%, sent %d B for %d B file", spec, reuse*100, p.NewBytes(), p.Size)
		if reuse < 0.95 {
			t.Errorf("spec %s: reuse %.2f below 95%%", spec, reuse*100)
		}
	}
}

func TestDeleteMiddle(t *testing.T) {
	old := rng.New(3).BytesN(2 << 20)
	newer := append(append([]byte(nil), old[:1<<20]...), old[1<<20+2000:]...)
	orc := &fileOracle{name: "map.pcd", data: old}
	p, err := Build(context.Background(), bytes.NewReader(newer), int64(len(newer)), "map.pcd", []string{"map.pcd"}, Options{Main: chunker.Spec{Avg: 8192}}, orc)
	if err != nil {
		t.Fatal(err)
	}
	if p.NewBytes() > 64<<10 {
		t.Errorf("deleted 2000 bytes but send %d", p.NewBytes())
	}
	t.Logf("delete: reused %.1f%% sent %d", float64(p.ReusedBytes())/float64(p.Size)*100, p.NewBytes())
}

func TestFixedChunkingLosesTailOnInsert(t *testing.T) {
	old := rng.New(4).BytesN(2 << 20)
	newer := append(append(append([]byte(nil), old[:1<<20]...), rng.New(5).BytesN(100)...), old[1<<20:]...)
	orc := &fileOracle{name: "map.pcd", data: old}
	p, err := Build(context.Background(), bytes.NewReader(newer), int64(len(newer)), "map.pcd", []string{"map.pcd"}, Options{Main: chunker.Spec{Fixed: true, Avg: 16384}}, orc)
	if err != nil {
		t.Fatal(err)
	}
	// Fixed chunking must show the classic failure: the tail after the
	// insertion is not reusable.
	if p.NewBytes() < 1<<20 {
		t.Errorf("fixed chunking unexpectedly reused the tail: sent %d", p.NewBytes())
	}
	t.Logf("fixed: sent %d of %d (%.1f%% reused)", p.NewBytes(), p.Size, float64(p.ReusedBytes())/float64(p.Size)*100)
}

// TestMergedRuns is the wire-protocol form of the oracle: runs of consecutive
// request IDs mapping to consecutive source bytes must produce byte-exact
// sources, including runs that start mid-batch.
func TestMergedRuns(t *testing.T) {
	old := rng.New(21).BytesN(2 << 20)
	var b []byte
	b = append(b, old[:700<<10]...)
	b = append(b, rng.New(22).BytesN(7000)...)
	b = append(b, old[707<<10:]...)
	o := &mergedOracle{name: "old", data: old}
	p, err := Build(context.Background(), bytes.NewReader(b), int64(len(b)), "new", []string{"old"},
		Options{Main: chunker.Spec{Avg: 8192}, Batch: 128}, o)
	if err != nil {
		t.Fatal(err)
	}
	if o.replies == 0 {
		t.Fatal("no oracle replies")
	}
	for _, pc := range p.Pieces {
		if pc.Kind != Reuse {
			continue
		}
		got := old[pc.SrcOff : pc.SrcOff+pc.Len]
		want := b[pc.Start : pc.Start+pc.Len]
		if !bytes.Equal(got, want) {
			t.Fatalf("merged-run plan has wrong source: piece new[%d:%d] src[%d:%d]",
				pc.Start, pc.Start+pc.Len, pc.SrcOff, pc.SrcOff+pc.Len)
		}
	}
	if p.NewBytes() > 64<<10 {
		t.Fatalf("sent %d bytes for a 7 KiB edit", p.NewBytes())
	}
}

// mergedOracle behaves like the real robot: it chunks the candidate at the
// requested spec and emits merged consecutive runs.
type mergedOracle struct {
	name    string
	data    []byte
	replies int
}

func (o *mergedOracle) Resolve(_ context.Context, req Request) (Reply, error) {
	o.replies++
	blocks := chunker.Chunk(o.data, req.Spec).Blocks
	type loc struct{ idx int }
	byID := map[hashid.ID]loc{}
	for i, b := range blocks {
		if _, ok := byID[b.ID]; !ok {
			byID[b.ID] = loc{idx: i}
		}
	}
	var runs []Run
	var cur *Run
	var curNext int64
	flush := func() {
		if cur != nil {
			runs = append(runs, *cur)
		}
		cur = nil
	}
	for i, id := range req.IDs {
		l, ok := byID[id]
		if !ok {
			flush()
			continue
		}
		b := blocks[l.idx]
		if cur != nil && b.Off == curNext {
			cur.Count++
			curNext = b.Off + b.Len
			continue
		}
		flush()
		cur = &Run{Index: uint32(i), Count: 1, Src: o.name, Off: b.Off}
		curNext = b.Off + b.Len
	}
	flush()
	return Reply{Runs: runs}, nil
}

func TestCoverageInvariant(t *testing.T) {
	for _, size := range []int64{0, 1, 100, 5000, 1<<20 + 7} {
		src := rng.New(uint64(size + 9)).BytesN(int(size))
		p, err := Build(context.Background(), bytes.NewReader(src), size, "f", []string{"f"}, Options{Main: chunker.Spec{Avg: 4096}}, &fileOracle{name: "f", data: src})
		if err != nil {
			t.Fatal(err)
		}
		var cursor int64
		for _, pc := range p.Pieces {
			if pc.Start != cursor {
				t.Fatalf("size %d: piece starts at %d, want %d", size, pc.Start, cursor)
			}
			if pc.Kind == New && pc.Len > 0 {
				t.Fatalf("size %d: identical file still has a new piece", size)
			}
			cursor += pc.Len
		}
		if cursor != size {
			t.Fatalf("size %d: coverage ended at %d", size, cursor)
		}
	}
}

func TestLargeInsertLoops(t *testing.T) {
	// Several edits: insert, delete, rewrite, append, all in one file.
	old := rng.New(6).BytesN(3 << 20)
	var b []byte
	b = append(b, old[:512<<10]...)
	b = append(b, rng.New(7).BytesN(300)...)
	b = append(b, old[512<<10+900:]...) // delete 900 bytes
	mid := len(b) / 2
	copy(b[mid:mid+2000], rng.New(8).BytesN(2000)) // rewrite 2 KiB
	b = append(b, rng.New(9).BytesN(4096)...)      // append
	orc := &fileOracle{name: "map.pcd", data: old}
	p, err := Build(context.Background(), bytes.NewReader(b), int64(len(b)), "map.pcd", []string{"map.pcd"}, Options{Main: chunker.Spec{Avg: 8192}}, orc)
	if err != nil {
		t.Fatal(err)
	}
	if p.NewBytes() > 48<<10 {
		t.Errorf("multi edit sent %d bytes", p.NewBytes())
	}
	for _, l := range p.Stats.Levels {
		t.Logf("level %d %s: %d ids, %d matched, %d bytes", l.Level, l.Spec, l.IDsQueried, l.IDsMatched, l.MatchedBytes)
	}
	if len(p.Stats.Levels) == 0 {
		t.Fatal("no level stats")
	}
}

func FuzzPlanCoverage(f *testing.F) {
	f.Add([]byte("hello world"), 0)
	f.Fuzz(func(t *testing.T, data []byte, edit int) {
		if len(data) > 1<<16 {
			return
		}
		old := append([]byte(nil), data...)
		var newer []byte
		switch edit % 4 {
		case 0:
			newer = append(append(append([]byte(nil), old[:len(old)/2]...), "XYZ"...), old[len(old)/2:]...)
		case 1:
			if len(old) > 10 {
				newer = append(append([]byte(nil), old[:len(old)/3]...), old[len(old)/3+10:]...)
			} else {
				newer = old
			}
		case 2:
			newer = old
		default:
			newer = append(append([]byte(nil), old...), "tail"...)
		}
		p, err := Build(context.Background(), bytes.NewReader(newer), int64(len(newer)), "f", []string{"f"}, Options{Main: chunker.Spec{Avg: 4096}}, &fileOracle{name: "f", data: old})
		if err != nil {
			t.Fatal(err)
		}
		var cur int64
		for _, pc := range p.Pieces {
			if pc.Start != cur || pc.Len < 0 {
				t.Fatalf("bad tiling: %+v cur=%d", p.Pieces, cur)
			}
			cur += pc.Len
		}
		if cur != int64(len(newer)) {
			t.Fatalf("coverage %d != %d", cur, len(newer))
		}
		if p.Stats.ReusedBytes < 0 || p.Stats.NewBytes < 0 {
			t.Fatal("negative stats")
		}
	})
}

func ExampleLevelsFor() {
	fmt.Println(LevelsFor(64<<20, chunker.Spec{Avg: 16384}))
	// Output: [cdc:131072 cdc:16384 cdc:2048 cdc:512]
}

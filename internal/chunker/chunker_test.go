package chunker

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"tunnel-sync/internal/rng"
)

func TestFixed(t *testing.T) {
	p := rng.New(1).BytesN(10000)
	r := Chunk(p, Spec{Fixed: true, Avg: 1024})
	if r.Size != 10000 {
		t.Fatalf("size %d", r.Size)
	}
	want := (10000 + 1023) / 1024
	if len(r.Blocks) != want {
		t.Fatalf("%d blocks, want %d", len(r.Blocks), want)
	}
	for i, b := range r.Blocks {
		if i == len(r.Blocks)-1 {
			continue
		}
		if b.Len != 1024 {
			t.Fatalf("block %d len %d", i, b.Len)
		}
	}
	if !bytes.Equal(p, rebuild(p, r.Blocks)) {
		t.Fatal("fixed blocks do not tile the input")
	}
}

func rebuild(p []byte, blocks []Block) []byte {
	var out []byte
	for _, b := range blocks {
		out = append(out, p[b.Off:b.Off+b.Len]...)
	}
	return out
}

// TestShiftResistance is the property the whole tool rests on: an insertion
// near the front moves the cut points only locally, so block IDs beyond the
// edit are unchanged.
func TestShiftResistance(t *testing.T) {
	old := rng.New(2).BytesN(8 << 20)
	for _, avg := range []int64{4096, 8192, 16384} {
		edited := append(append(append([]byte(nil), old[:1<<20]...), rng.New(3).BytesN(50)...), old[1<<20:]...)
		a := Chunk(old, Spec{Avg: avg})
		b := Chunk(edited, Spec{Avg: avg})
		// Compare the content IDs of every block on both sides: the bytes
		// that keep their chunking are exactly the bytes a sync could reuse.
		var reused int64
		seen := map[[32]byte]bool{}
		for _, blk := range a.Blocks {
			seen[sumOf(old[blk.Off:blk.Off+blk.Len])] = true
		}
		for _, blk := range b.Blocks {
			if seen[sumOf(edited[blk.Off:blk.Off+blk.Len])] {
				reused += blk.Len
			}
		}
		if frac := float64(reused) / float64(len(edited)); frac < 0.97 {
			t.Fatalf("avg %d: only %.1f%% of edited bytes keep their chunking", avg, frac*100)
		}
	}
}

func sumOf(p []byte) [32]byte { return sha256.Sum256(p) }

func TestParse(t *testing.T) {
	cases := []struct {
		in    string
		fixed bool
		avg   int64
		err   bool
	}{
		{"cdc:8192", false, 8192, false},
		{"cdc:4096", false, 4096, false},
		{"fixed:16384", true, 16384, false},
		{"8192", false, 8192, false},
		{"8k", false, 8192, false},
		{"1m", false, 1 << 20, false},
		{"cdc:3000", false, 0, true}, // not a power of two
		{"cdc:100", false, 0, true},  // too small
		{"auto", false, 0, true},
		{"", false, 0, true},
	}
	for _, c := range cases {
		s, err := Parse(c.in)
		if c.err {
			if err == nil {
				t.Errorf("Parse(%q) should fail", c.in)
			}
			continue
		}
		if err != nil {
			t.Errorf("Parse(%q): %v", c.in, err)
			continue
		}
		if s.Fixed != c.fixed || s.Avg != c.avg {
			t.Errorf("Parse(%q)=%+v", c.in, s)
		}
	}
}

func TestAutoFor(t *testing.T) {
	for size, want := range map[int64]int64{
		100 << 10: 4096, 4 << 20: 8192, 32 << 20: 16384, 200 << 20: 32768, 2 << 30: 65536,
	} {
		if got := AutoFor(size).Avg; got != want {
			t.Errorf("AutoFor(%d)=%d want %d", size, got, want)
		}
	}
}

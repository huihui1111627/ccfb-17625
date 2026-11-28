package rng

import "testing"

func TestDeterministic(t *testing.T) {
	a, b := New(1234), New(1234)
	for i := 0; i < 1000; i++ {
		if a.Uint64() != b.Uint64() {
			t.Fatalf("streams diverged at %d", i)
		}
	}
	c := New(99)
	if a.Uint64() == c.Uint64() {
		t.Fatal("different seeds produced the same first value")
	}
}

func TestBytesStable(t *testing.T) {
	a, b := New(7), New(7)
	ba, bb := a.BytesN(1000), b.BytesN(1000)
	for i := range ba {
		if ba[i] != bb[i] {
			t.Fatalf("byte %d differs", i)
		}
	}
	// Sanity: nonzero distribution.
	seen := map[byte]bool{}
	for _, v := range ba {
		seen[v] = true
	}
	if len(seen) < 200 {
		t.Fatalf("only %d distinct bytes, not random enough", len(seen))
	}
}

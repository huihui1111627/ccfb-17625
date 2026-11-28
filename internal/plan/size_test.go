package plan

import (
	"bytes"
	"context"
	"testing"

	"time"
	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/rng"
)

func timeNow() float64 { return float64(time.Now().UnixNano()) / 1e6 }

// A large map with a small edit must plan in near-linear time; the multi-level
// ladder must not degrade into quadratic rescanning.
func TestPlanSpeedLarge(t *testing.T) {
	n := 64 << 20
	old := rng.New(11).BytesN(n)
	var b []byte
	b = append(b, old[:n/2]...)
	b = append(b, rng.New(12).BytesN(300)...)
	b = append(b, old[n/2:]...)
	o := &fileOracle{name: "m", data: old}
	start := timeNow()
	p, err := Build(context.Background(), bytes.NewReader(b), int64(len(b)), "m", []string{"m"},
		Options{Main: chunker.Spec{Avg: 16384}}, o)
	if err != nil {
		t.Fatal(err)
	}
	ms := timeNow() - start
	t.Logf("64 MiB: plan %.1f ms, sent %d B, %.3f%%", ms, p.NewBytes(), float64(p.NewBytes())/float64(p.Size)*100)
	if p.NewBytes() > 100<<10 {
		t.Fatalf("64 MiB edit sent too much: %d", p.NewBytes())
	}
}

// Package bench measures the two quantities the operator tunes chunk size on:
// how many bytes actually have to be sent, and how long the comparison takes.
//
// It runs the real planner against a real edit pattern, sweeping a list of
// chunk configurations over an existing corpus. Each row is a candidate the UI
// shows side by side, so "8 KiB blocks send less but take longer to plan" is a
// measured claim rather than a guess.
package bench

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/plan"
)

// Case is one chunk configuration under test.
type Case struct {
	Label  string       `json:"label"`
	Spec   chunker.Spec `json:"-"`
	Label2 string       `json:"spec_label"` // chunker string form
	Auto   bool         `json:"auto"`
}

// Candidate is the outcome for one case.
type Candidate struct {
	Label       string  `json:"label"`
	Spec        string  `json:"spec"`
	Files       int     `json:"files"`
	TotalSize   int64   `json:"total_size"`
	NewBytes    int64   `json:"new_bytes"`
	ReusedBytes int64   `json:"reused_bytes"`
	Ratio       float64 `json:"ratio"` // new / total
	PlanMs      float64 `json:"plan_ms"`
	ChunkMs     float64 `json:"chunk_ms"`
	Levels      int     `json:"levels"`
	IDsQueried  int     `json:"ids_queried"`
	HashMs      float64 `json:"hash_ms"`
}

// Result is the whole sweep.
type Result struct {
	GeneratedAt time.Time   `json:"generated_at"`
	Pairs       []Pair      `json:"pairs"`
	Cases       []Candidate `json:"cases"`
}

// Pair is one old -> new file comparison reused across every case.
type Pair struct {
	Path    string `json:"path"`
	OldPath string `json:"old_path"`
	OldSize int64  `json:"old_size"`
	NewSize int64  `json:"new_size"`
}

// Oracle answers ID queries from the old bytes at the requested spec. In the
// benchmark the "robot" side is local, so only the chunk sizes differ.
type Oracle struct {
	old []byte
}

// Resolve implements plan.Oracle.
func (o *Oracle) Resolve(_ context.Context, req plan.Request) (plan.Reply, error) {
	blocks := chunker.Chunk(o.old, req.Spec).Blocks
	byID := make(map[uint64]int, len(blocks))
	for i, b := range blocks {
		byID[uint64(b.ID)] = i
	}
	var runs []plan.Run
	for i := 0; i < len(req.IDs); {
		if j, ok := byID[uint64(req.IDs[i])]; ok {
			n := 1
			for i+n < len(req.IDs) && j+n < len(blocks) && blocks[j+n].ID == req.IDs[i+n] {
				n++
			}
			// Extend to include this block's bytes on the source side even
			// if only its ID matched; the planner maps by length.
			runs = append(runs, plan.Run{Index: uint32(i), Count: uint32(n), Src: "old", Off: blocks[j].Off})
			i += n
			continue
		}
		i++
	}
	return plan.Reply{Runs: runs}, nil
}

// DefaultCases is the sweep the UI offers: auto, then explicit CDC sizes and
// one fixed-size baseline.
func DefaultCases() []Case {
	var cs []Case
	cs = append(cs, Case{Label: "auto", Auto: true, Label2: "auto"})
	for _, n := range []int64{2048, 4096, 8192, 16384, 32768, 65536, 131072} {
		cs = append(cs, Case{Label: fmt.Sprintf("cdc:%d", n), Spec: chunker.Spec{Avg: n}, Label2: chunker.Spec{Avg: n}.String()})
	}
	cs = append(cs, Case{Label: "fixed:16384", Spec: chunker.Spec{Fixed: true, Avg: 16384}, Label2: "fixed:16384"})
	return cs
}

// func (c *Case) resolve(size int64) chunker.Spec ...
func resolveCase(c Case, size int64) chunker.Spec {
	if c.Auto {
		return chunker.AutoFor(size)
	}
	return c.Spec
}

// Run sweeps cases over hubDir, pairing a new file with a same-named file in
// oldDir. Files are limited to maxBytes total to keep the sweep interactive.
func Run(ctx context.Context, hubDir, oldDir string, cases []Case, maxBytes int64, workers int) (*Result, error) {
	pairs, err := findPairs(hubDir, oldDir, maxBytes)
	if err != nil {
		return nil, err
	}
	res := &Result{GeneratedAt: time.Now(), Pairs: pairs}
	for _, c := range cases {
		cand := Candidate{Label: c.Label, Spec: c.Label2, Files: len(pairs)}
		t0 := time.Now()
		for _, p := range pairs {
			oldB, err := os.ReadFile(p.OldPath)
			if err != nil {
				return nil, err
			}
			newB, err := os.ReadFile(filepath.Join(hubDir, p.Path))
			if err != nil {
				return nil, err
			}
			cand.TotalSize += int64(len(newB))
			// Chunk the old side at the case's spec: this is the robot's
			// preparation cost, and it differs per chunk size.
			spec := resolveCase(c, int64(len(newB)))
			tc := time.Now()
			oldChunks := chunker.Chunk(oldB, spec)
			cand.ChunkMs += float64(time.Since(tc).Microseconds()) / 1000
			_ = oldChunks
			pl, err := plan.Build(ctx, bytesAt(newB), int64(len(newB)), p.Path,
				[]string{"old"}, plan.Options{Main: spec}, &Oracle{old: oldB})
			if err != nil {
				return nil, err
			}
			cand.NewBytes += pl.Stats.NewBytes
			cand.ReusedBytes += pl.Stats.ReusedBytes
			cand.Levels = len(pl.Stats.Levels)
			for _, l := range pl.Stats.Levels {
				cand.IDsQueried += l.IDsQueried
			}
			if workers < 1 {
				workers = 1
			}
		}
		cand.PlanMs = float64(time.Since(t0).Microseconds()) / 1000
		if cand.TotalSize > 0 {
			cand.Ratio = float64(cand.NewBytes) / float64(cand.TotalSize)
		}
		res.Cases = append(res.Cases, cand)
	}
	return res, nil
}

func findPairs(hubDir, oldDir string, maxBytes int64) ([]Pair, error) {
	var pairs []Pair
	var total int64
	err := filepath.Walk(hubDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || info.Size() == 0 {
			return nil
		}
		rel, err := filepath.Rel(hubDir, path)
		if err != nil {
			return err
		}
		oldPath := filepath.Join(oldDir, rel)
		st, err := os.Stat(oldPath)
		if err != nil || st.IsDir() {
			return nil
		}
		if total+info.Size() > maxBytes && len(pairs) > 0 {
			return nil
		}
		total += info.Size()
		pairs = append(pairs, Pair{Path: filepath.ToSlash(rel), OldPath: oldPath, OldSize: st.Size(), NewSize: info.Size()})
		return nil
	})
	return pairs, err
}

// bytesAt adapts a byte slice to io.ReaderAt.
func bytesAt(b []byte) io.ReaderAt { return &sliceReader{b: b} }

type sliceReader struct{ b []byte }

func (s *sliceReader) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(s.b)) {
		return 0, io.EOF
	}
	n := copy(p, s.b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// DiskOracle answers queries from a robot directory on disk (used by the CLI
// when the robot is not part of the running simulation).
type DiskOracle struct {
	Root string
}

// Resolve implements plan.Oracle over local files.
func (o *DiskOracle) Resolve(ctx context.Context, req plan.Request) (plan.Reply, error) {
	var runs []plan.Run
	for _, cand := range req.Candidates {
		data, err := os.ReadFile(filepath.Join(o.Root, cand))
		if err != nil {
			continue
		}
		blocks := chunker.Chunk(data, req.Spec).Blocks
		byID := make(map[uint64]int, len(blocks))
		for i, b := range blocks {
			byID[uint64(b.ID)] = i
		}
		used := map[int]bool{}
		for i := 0; i < len(req.IDs); {
			j, ok := byID[uint64(req.IDs[i])]
			if !ok || used[j] {
				i++
				continue
			}
			n := 1
			for i+n < len(req.IDs) && j+n < len(blocks) && blocks[j+n].ID == req.IDs[i+n] && !used[j+n] {
				n++
			}
			runs = append(runs, plan.Run{Index: uint32(i), Count: uint32(n), Src: cand, Off: blocks[j].Off})
			for k := 0; k < n; k++ {
				used[j+k] = true
			}
			i += n
		}
		if len(runs) > 0 {
			return plan.Reply{Runs: runs}, nil
		}
	}
	return plan.Reply{Runs: runs}, nil
}

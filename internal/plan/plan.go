// Package plan decides which byte ranges of a new file can be assembled from
// data the robot already holds, and which ranges have to travel over the radio.
//
// The algorithm is a multi-resolution content-defined match. The file is
// chunked first with a coarse content-defined spec. Chunks whose content
// identity already exists in a candidate file on the robot are reused whole;
// the spans that do not match are chunked finer, and the process repeats down
// to a few hundred bytes. Because every cut point is decided by content, an
// insertion or deletion only disturbs matching around the edit: the cut points
// reconverge within a block or two and the rest of the file — including
// everything after the edit — is reused.
//
// The hub never ships block fingerprints. It ships the content identities of
// the chunks it could not reuse; the robot looks them up in a local index built
// at the requested spec and answers with runs of consecutive matches. Block
// identities are content identities, so a match is a byte-for-byte match.
package plan

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math/bits"
	"strings"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/hashid"
)

// Kind says where a piece of the new file comes from.
type Kind string

const (
	// New means the piece was sent from the hub.
	New Kind = "new"
	// Reuse means the piece is copied on the robot out of a file it already
	// has (or out of a partially staged download of the same file).
	Reuse Kind = "reuse"
)

// Piece is one contiguous range of the target file with a single provenance.
type Piece struct {
	Kind    Kind   `json:"kind"`
	Start   int64  `json:"start"`
	Len     int64  `json:"len"`
	SrcPath string `json:"src_path,omitempty"`
	SrcOff  int64  `json:"src_off,omitempty"`
	Level   int    `json:"level"` // resolution level that found the match
}

// End is Start+Len.
func (p Piece) End() int64 { return p.Start + p.Len }

// Request asks the robot to look up content identities in its candidate files
// chunked at Spec. The engine wraps this in one metered radio exchange.
//
// The IDs are always a contiguous run of target file blocks within one span,
// so a robot match of k consecutive IDs means k consecutive source bytes.
type Request struct {
	Level      int          `json:"level"`
	Spec       chunker.Spec `json:"spec"`
	Candidates []string     `json:"candidates"`
	IDs        []hashid.ID  `json:"-"`
}

// Run is a run of consecutive request IDs that matched consecutive bytes of one
// candidate file. Index is the position in the request's ID slice.
type Run struct {
	Index uint32 `json:"i"`
	Count uint32 `json:"n"`
	Src   string `json:"src"`
	Off   int64  `json:"off"`
}

// Reply is the robot's answer to a Request.
type Reply struct {
	Runs []Run `json:"runs"`
}

// Oracle resolves a Request against the candidate files the robot holds.
type Oracle interface {
	Resolve(ctx context.Context, req Request) (Reply, error)
}

// Options controls planning.
type Options struct {
	Main   chunker.Spec   // required; zero means auto from size
	Levels []chunker.Spec // optional override of the derived ladder
	Batch  int            // IDs per radio exchange, default 2048
}

// LevelStat is the per-resolution summary shown in the UI.
type LevelStat struct {
	Level        int    `json:"level"`
	Spec         string `json:"spec"`
	Queries      int    `json:"queries"`
	IDsQueried   int    `json:"ids_queried"`
	IDsMatched   int    `json:"ids_matched"`
	MatchedBytes int64  `json:"matched_bytes"`
}

// Stats accumulates planning work.
type Stats struct {
	Levels      []LevelStat `json:"levels"`
	ReusedBytes int64       `json:"reused_bytes"`
	NewBytes    int64       `json:"new_bytes"`
}

// Plan is the result for one file.
type Plan struct {
	Target     string         `json:"target"`
	Size       int64          `json:"size"`
	Sum        [32]byte       `json:"-"`
	SumHex     string         `json:"sum"`
	MainSpec   chunker.Spec   `json:"main_spec"`
	Levels     []chunker.Spec `json:"-"`
	Candidates []string       `json:"candidates"`
	Pieces     []Piece        `json:"pieces"`
	Stats      Stats          `json:"stats"`
}

// ReusedBytes reports the bytes the robot assembles locally.
func (p *Plan) ReusedBytes() int64 { return p.Stats.ReusedBytes }

// NewBytes reports the bytes the hub must send.
func (p *Plan) NewBytes() int64 { return p.Stats.NewBytes }

// DefaultBatch is the ID count per exchange when Options.Batch is zero.
const DefaultBatch = 2048

// LevelsFor derives the resolution ladder for a file. The coarse rung reduces
// the identity traffic a large file costs; the finer rungs shrink the amount of
// bytes lost around an edit. Fixed-size chunking gets no ladder: its point is
// to be compared against content-defined chunking.
func LevelsFor(size int64, main chunker.Spec) []chunker.Spec {
	if main.Fixed || main.Avg <= 0 || main.Avg >= 1<<20 {
		return []chunker.Spec{main}
	}
	lv := make([]chunker.Spec, 0, 4)
	if main.Avg < 128<<10 && size >= 32*main.Avg {
		c := main.Avg * 8
		if c < 128<<10 {
			c = 128 << 10
		}
		if c > 1<<20 {
			c = 1 << 20
		}
		lv = append(lv, chunker.Spec{Avg: nextPow2(c)})
	}
	lv = append(lv, main)
	for _, f := range []int64{main.Avg / 8, 512} {
		if f >= 256 && f < lv[len(lv)-1].Avg {
			lv = append(lv, chunker.Spec{Avg: nextPow2(f)})
		}
	}
	return lv
}

func nextPow2(n int64) int64 {
	if n <= 1 {
		return 1
	}
	if n&(n-1) == 0 {
		return n
	}
	return 1 << bits.Len64(uint64(n))
}

// span is one still-unresolved byte range of the target.
type span struct{ start, end int64 }

// blockRef is one target chunk at some resolution.
type blockRef struct {
	off, length int64
	id          hashid.ID
	group       int // index of the span it belongs to
}

// match is one resolved chunk: target [start,start+length) maps to a candidate.
type match struct {
	start, length int64
	src           string
	srcOff        int64
	level         int
}

// Build plans a transfer for one target file, reading its bytes through ra
// (random access, e.g. a file on the hub) and resolving identities through
// oracle (the robot across the radio).
func Build(ctx context.Context, ra io.ReaderAt, size int64, target string, candidates []string, opt Options, oracle Oracle) (*Plan, error) {
	if opt.Main.Avg <= 0 {
		opt.Main = chunker.AutoFor(size)
	}
	batch := opt.Batch
	if batch <= 0 {
		batch = DefaultBatch
	}
	if batch > 1<<20 {
		batch = 1 << 20
	}
	levels := opt.Levels
	if len(levels) == 0 {
		levels = LevelsFor(size, opt.Main)
	}

	p := &Plan{
		Target:     target,
		Size:       size,
		MainSpec:   opt.Main,
		Levels:     levels,
		Candidates: candidates,
	}
	sum, err := hashFile(ra, size)
	if err != nil {
		return nil, err
	}
	p.Sum = sum
	p.SumHex = hex.EncodeToString(sum[:])
	if size == 0 {
		p.Pieces = []Piece{{Kind: New, Start: 0, Len: 0}}
		return p, nil
	}

	var (
		matched []match
		spans   = []span{{0, size}}
	)
	for li, spec := range levels {
		lstat := LevelStat{Level: li, Spec: spec.String()}
		if len(spans) == 0 {
			p.Stats.Levels = append(p.Stats.Levels, lstat)
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var all []blockRef
		for gi, s := range spans {
			blks, err := chunkSpan(ra, s, spec)
			if err != nil {
				return nil, err
			}
			for _, b := range blks {
				b.group = gi
				all = append(all, b)
			}
		}
		// Resolve inside each span separately: a run of IDs is contiguous
		// only inside a span, so batching across a span boundary would
		// mis-map target offsets.
		for gi, s := range spans {
			var group []blockRef
			for _, b := range all {
				if b.group == gi && b.off >= s.start && b.off < s.end {
					group = append(group, b)
				}
			}
			for base := 0; base < len(group); base += batch {
				end := base + batch
				if end > len(group) {
					end = len(group)
				}
				ids := make([]hashid.ID, end-base)
				for i, b := range group[base:end] {
					ids[i] = b.id
				}
				lstat.Queries++
				lstat.IDsQueried += len(ids)
				rep, err := oracle.Resolve(ctx, Request{Level: li, Spec: spec, Candidates: candidates, IDs: ids})
				if err != nil {
					return nil, err
				}
				runs := indexRuns(rep)
				for i, b := range group[base:end] {
					r, ok := runs[i]
					if !ok || !candidateOK(r.Src, candidates) {
						continue
					}
					if r.Index+r.Count > uint32(len(ids)) {
						continue
					}
					// Map the position inside the run to a source offset:
					// Off is the offset of the block at r.Index, so add
					// the lengths of the intervening (matched, hence
					// equal-length) blocks.
					var pre int64
					for k := uint32(0); k < uint32(i)-r.Index && int(r.Index+k) < len(ids); k++ {
						pre += group[base+int(r.Index+k)].length
					}
					matched = append(matched, match{
						start: b.off, length: b.length,
						src: r.Src, srcOff: r.Off + pre, level: li,
					})
					lstat.IDsMatched++
					lstat.MatchedBytes += b.length
				}
			}
		}
		// Chunks that matched leave the unresolved set; the rest carry over
		// to the next, finer resolution.
		next := make([]span, 0, len(spans))
		for gi, s := range spans {
			cur := s.start
			for _, b := range all {
				if b.group != gi {
					continue
				}
				if !hasMatchAt(matched, li, b.off) {
					continue
				}
				if b.off > cur {
					next = append(next, span{cur, b.off})
				}
				if b.off+b.length > cur {
					cur = b.off + b.length
				}
			}
			if cur < s.end {
				next = append(next, span{cur, s.end})
			}
		}
		spans = next
		p.Stats.Levels = append(p.Stats.Levels, lstat)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.Pieces = buildPieces(size, matched)
	for _, pc := range p.Pieces {
		if pc.Kind == Reuse {
			p.Stats.ReusedBytes += pc.Len
		} else {
			p.Stats.NewBytes += pc.Len
		}
	}
	if p.Stats.ReusedBytes+p.Stats.NewBytes != size {
		return nil, fmt.Errorf("plan: internal error: pieces cover %d of %d bytes",
			p.Stats.ReusedBytes+p.Stats.NewBytes, size)
	}
	return p, nil
}

func hasMatchAt(matches []match, level int, off int64) bool {
	for _, m := range matches {
		if m.level == level && m.start == off {
			return true
		}
	}
	return false
}

func candidateOK(src string, cands []string) bool {
	for _, c := range cands {
		if c == src {
			return true
		}
	}
	return false
}

// indexRuns maps every request position covered by a run to its run. It is
// linear in the reply size, not quadratic.
func indexRuns(rep Reply) map[int]Run {
	out := make(map[int]Run, len(rep.Runs))
	for _, r := range rep.Runs {
		if r.Count == 0 {
			continue
		}
		for i := uint32(0); i < r.Count; i++ {
			out[int(r.Index+i)] = r
		}
	}
	return out
}

func chunkSpan(ra io.ReaderAt, s span, spec chunker.Spec) ([]blockRef, error) {
	if s.end <= s.start {
		return nil, nil
	}
	res, err := chunker.Read(io.NewSectionReader(ra, s.start, s.end-s.start), spec)
	if err != nil {
		return nil, err
	}
	out := make([]blockRef, len(res.Blocks))
	for i, b := range res.Blocks {
		out[i] = blockRef{off: b.Off + s.start, length: b.Len, id: b.ID}
	}
	return out, nil
}

func hashFile(ra io.ReaderAt, size int64) ([32]byte, error) {
	h := sha256.New()
	if size > 0 {
		if _, err := io.CopyBuffer(h, io.NewSectionReader(ra, 0, size), make([]byte, 1<<20)); err != nil {
			return [32]byte{}, err
		}
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

// buildPieces tiles [0,size) from the matched chunks. Adjacent matches from the
// same source with contiguous source offsets merge into one piece, and adjacent
// unmatched bytes merge into one new piece.
func buildPieces(size int64, matched []match) []Piece {
	sortMatches(matched)
	var pieces []Piece
	cursor := int64(0)
	for _, m := range matched {
		if m.start > cursor {
			pieces = append(pieces, Piece{Kind: New, Start: cursor, Len: m.start - cursor})
			cursor = m.start
		}
		if m.start < cursor {
			if m.start+m.length <= cursor {
				continue
			}
			m.srcOff += cursor - m.start
			m.length -= cursor - m.start
			m.start = cursor
		}
		pieces = append(pieces, Piece{
			Kind: Reuse, Start: m.start, Len: m.length,
			SrcPath: m.src, SrcOff: m.srcOff, Level: m.level,
		})
		cursor = m.start + m.length
	}
	if cursor < size {
		pieces = append(pieces, Piece{Kind: New, Start: cursor, Len: size - cursor})
	}
	out := pieces[:0]
	for _, pc := range pieces {
		if pc.Len <= 0 {
			continue
		}
		if n := len(out); n > 0 {
			last := &out[n-1]
			if last.End() == pc.Start {
				if last.Kind == New && pc.Kind == New {
					last.Len += pc.Len
					continue
				}
				if last.Kind == Reuse && pc.Kind == Reuse &&
					last.SrcPath == pc.SrcPath && last.SrcOff+last.Len == pc.SrcOff {
					last.Len += pc.Len
					continue
				}
			}
		}
		out = append(out, pc)
	}
	if len(out) == 0 {
		out = []Piece{{Kind: New, Start: 0, Len: 0}}
	}
	return out
}

func sortMatches(a []match) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j].start < a[j-1].start; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// Span is a new-byte transfer range for the engine's sender.
type Span struct {
	Start int64 `json:"start"`
	Len   int64 `json:"len"`
}

// NewSpans lists the ranges that must be sent, in order.
func (p *Plan) NewSpans() []Span {
	var out []Span
	for _, pc := range p.Pieces {
		if pc.Kind == New && pc.Len > 0 {
			out = append(out, Span{Start: pc.Start, Len: pc.Len})
		}
	}
	return out
}

// Summary is a short human-readable description for logs.
func (p *Plan) Summary() string {
	return fmt.Sprintf("%s: %d bytes, %d reused, %d new, %d pieces",
		p.Target, p.Size, p.Stats.ReusedBytes, p.Stats.NewBytes, len(p.Pieces))
}

// ParseCandidates splits a comma-separated candidate list.
func ParseCandidates(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := parts[:0]
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

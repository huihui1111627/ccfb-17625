package engine

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/hashid"
	"tunnel-sync/internal/plan"
)

// ClientConfig configures a robot-side Client.
type ClientConfig struct {
	Root    string
	WorkDir string
	Spec    chunker.Spec
	UseAuto bool
	// QuickWeight and IDWeight are retained for compatibility and unused.
	QuickWeight int
	IDWeight    int
	MinSize     int64
	// DeleteExtras removes robot files the hub no longer has. The hub also
	// gates deletion; the client performs it when either side enables it.
	DeleteExtras bool
	// DeletableGlobs limits deletion to matching paths; empty means every
	// extra is deletable.
	DeletableGlobs []string
	// Excludes are wildmatch patterns for local files to ignore.
	Excludes []string
	// MaxCandidates caps how many candidate files one resolve chunks
	// (default 200). Candidates beyond it are ignored.
	MaxCandidates int
}

// LocalFile is one file visible to a client scan.
type LocalFile struct {
	Path    string    `json:"path"`
	Size    int64     `json:"size"`
	ModTime time.Time `json:"mod_time"`
}

// fileMeta caches a file's hash and mtime so repeated scans do not re-read
// gigabytes.
type fileMeta struct {
	Size  int64    `json:"size"`
	MTime int64    `json:"mtime"`
	Sum   [32]byte `json:"-"`
}

// indexDB is the persisted client file index.
type indexDB struct {
	Files map[string]fileMeta `json:"files"`
}

// chunkKey identifies a cached chunking of one file at one spec.
type chunkKey struct {
	path  string
	fixed bool
	avg   int64
}

// chunkRef is one block of a chunked candidate file.
type chunkRef struct {
	off, length int64
	id          hashid.ID
}

// chunkIndex is a candidate file chunked at one spec plus an ID lookup.
type chunkIndex struct {
	mtime  int64
	size   int64
	blocks []chunkRef
	byID   map[hashid.ID][]int32
}

// Client is the robot end of the link. It answers plan resolve requests,
// stages files, receives new blocks, verifies and commits, and deletes extras
// on request.
//
// A Client is safe for concurrent use: resolve requests may arrive from
// several hub files, and the UI may read a scan at the same time.
type Client struct {
	cfg  ClientConfig
	excl *globSet

	mu    sync.Mutex
	idx   *indexDB
	cache map[chunkKey]*chunkIndex
	dirty bool

	stageMu sync.Mutex

	// lastInventory caches the most recent PushInventory result.
	invMu sync.Mutex
	inv   *Inventory
}

// NewClient builds a client over cc.Root. The WorkDir holds the staged files
// and the persisted index; it must not be inside Root.
func NewClient(cc ClientConfig) (*Client, error) {
	if err := applyClientDefaults(&cc); err != nil {
		return nil, err
	}
	excl, err := newGlobSet(cc.Excludes)
	if err != nil {
		return nil, fmt.Errorf("engine: client excludes: %w", err)
	}
	if cc.MaxCandidates <= 0 {
		cc.MaxCandidates = 200
	}
	c := &Client{cfg: cc, excl: excl, cache: map[chunkKey]*chunkIndex{}}
	if err := c.loadIndex(); err != nil {
		// A corrupt index is rebuilt, not fatal.
		c.idx = &indexDB{Files: map[string]fileMeta{}}
	}
	if err := os.MkdirAll(c.stageDir(), 0o755); err != nil {
		return nil, err
	}
	return c, nil
}

// Config returns the effective client configuration.
func (c *Client) Config() ClientConfig { return c.cfg }

// Root is the client root.
func (c *Client) Root() string { return c.cfg.Root }

// WorkDir is the client scratch directory.
func (c *Client) WorkDir() string { return c.cfg.WorkDir }

func (c *Client) indexPath() string { return filepath.Join(c.cfg.WorkDir, "client.idx") }

func (c *Client) stageDir() string { return filepath.Join(c.cfg.WorkDir, "stage") }

func (c *Client) loadIndex() error {
	b, err := os.ReadFile(c.indexPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			c.idx = &indexDB{Files: map[string]fileMeta{}}
			return nil
		}
		return err
	}
	var db indexDB
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&db); err != nil {
		return err
	}
	if db.Files == nil {
		db.Files = map[string]fileMeta{}
	}
	c.idx = &db
	return nil
}

// saveIndex persists the index atomically. It is a no-op when nothing changed.
func (c *Client) saveIndex() error {
	c.mu.Lock()
	dirty := c.dirty
	c.mu.Unlock()
	if !dirty {
		return nil
	}
	c.mu.Lock()
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(c.idx)
	c.dirty = false
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if err := writeFileAtomic(c.indexPath(), b.Bytes()); err != nil {
		return err
	}
	return nil
}

// abs resolves a clean relative path under the client root.
func (c *Client) abs(rel string) (string, error) {
	clean, err := cleanRel(rel)
	if err != nil {
		return "", err
	}
	return joinRel(c.cfg.Root, clean), nil
}

// Scan lists the client's files, hashing new or changed ones.
func (c *Client) Scan() ([]LocalFile, error) {
	return c.scan(false)
}

// scan walks Root and returns local files. When refresh is true every file is
// re-hashed; otherwise the (size,mtime) index decides.
func (c *Client) scan(refresh bool) ([]LocalFile, error) {
	root := c.cfg.Root
	var out []LocalFile
	work := c.cfg.WorkDir
	werr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if p == root {
			return nil
		}
		if d.IsDir() {
			if p == filepath.Clean(work) || underBase(p, work) || isScratchName(d.Name()) || isScratchDir(p, work) {
				return filepath.SkipDir
			}
			rel, rerr := relSlash(root, p)
			if rerr == nil && (c.excl.Match(rel) || c.excl.Match(rel+"/")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if isScratchName(d.Name()) || strings.HasSuffix(d.Name(), ".synctmp") {
			return nil
		}
		rel, rerr := relSlash(root, p)
		if rerr != nil || c.excl.Match(rel) {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		if _, herr := c.fileSum(rel, info, refresh); herr != nil {
			return nil
		}
		out = append(out, LocalFile{Path: rel, Size: info.Size(), ModTime: info.ModTime()})
		return nil
	})
	if werr != nil {
		return nil, fmt.Errorf("engine: client scan %s: %w", root, werr)
	}
	if err := c.saveIndex(); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// fileSum returns a file's hash, from the index when (size,mtime) match.
func (c *Client) fileSum(rel string, info fs.FileInfo, refresh bool) ([32]byte, error) {
	c.mu.Lock()
	m, ok := c.idx.Files[rel]
	c.mu.Unlock()
	if ok && !refresh && m.Size == info.Size() && m.MTime == info.ModTime().UnixNano() {
		return m.Sum, nil
	}
	abs, err := c.abs(rel)
	if err != nil {
		return [32]byte{}, err
	}
	sum, n, err := hashPath(abs)
	if err != nil {
		return [32]byte{}, err
	}
	c.mu.Lock()
	c.idx.Files[rel] = fileMeta{Size: n, MTime: info.ModTime().UnixNano(), Sum: sum}
	c.dirty = true
	c.mu.Unlock()
	return sum, nil
}

// PushInventory builds the robot's file list. The inventory carries paths,
// sizes and hashes only; reuse is resolved by plan.Requests.
func (c *Client) PushInventory() *Inventory {
	files, err := c.Scan()
	inv := &Inventory{Root: c.cfg.Root}
	if err != nil {
		inv.Err = err.Error()
	}
	for _, f := range files {
		c.mu.Lock()
		m := c.idx.Files[f.Path]
		c.mu.Unlock()
		inv.Files = append(inv.Files, FileIndex{Path: f.Path, Size: f.Size, Sum: m.Sum, ModUnix: f.ModTime.UnixNano()})
	}
	c.invMu.Lock()
	c.inv = inv
	c.invMu.Unlock()
	return inv
}

// Inventory returns the last PushInventory result without rescanning.
func (c *Client) Inventory() *Inventory {
	c.invMu.Lock()
	defer c.invMu.Unlock()
	return c.inv
}

// Verify hashes a file under Root (or an absolute path inside Root) with
// SHA-256.
func (c *Client) Verify(p string) ([32]byte, error) {
	abs := p
	if !filepath.IsAbs(p) {
		a, err := c.abs(p)
		if err != nil {
			return [32]byte{}, err
		}
		abs = a
	}
	return hashPathSum(abs)
}

func hashPathSum(p string) ([32]byte, error) {
	sum, _, err := hashPath(p)
	return sum, err
}

// ---------------------------------------------------------------------------
// Message handling
// ---------------------------------------------------------------------------

// Peer adapts a Client to the hub's RegisterPeer signature.
func (c *Client) Peer() func(*Message) (*Message, error) { return c.Handle }

// Handle processes one request message and returns the reply.
func (c *Client) Handle(m *Message) (*Message, error) {
	switch m.Kind {
	case KindInventory:
		return &Message{Kind: KindInventory, Inventory: c.PushInventory()}, nil
	case KindResolve:
		if m.Resolve == nil {
			return nil, errors.New("engine: resolve without request")
		}
		rep, err := c.Resolve(*m.Resolve)
		if err != nil {
			return &Message{Kind: KindResolve, Runs: &plan.Reply{}, Error: err.Error()}, nil
		}
		return &Message{Kind: KindResolve, Runs: &rep}, nil
	case KindStage:
		if m.Stage == nil {
			return nil, errors.New("engine: stage without request")
		}
		sr, err := c.Stage(*m.Stage)
		if err != nil {
			sr = &StageReply{Err: err.Error()}
		}
		return &Message{Kind: KindStage, StageReply: sr}, nil
	case KindData:
		if m.Data == nil {
			return nil, errors.New("engine: data without request")
		}
		err := c.WriteData(*m.Data)
		ack := &Ack{OK: err == nil}
		if err != nil {
			ack.Err = err.Error()
		}
		return &Message{Kind: KindData, Ack: ack}, nil
	case KindCommit:
		if m.Commit == nil {
			return nil, errors.New("engine: commit without request")
		}
		return &Message{Kind: KindCommit, CommitDone: c.Commit(*m.Commit)}, nil
	case KindDelete:
		if m.Delete == nil {
			return nil, errors.New("engine: delete without request")
		}
		return &Message{Kind: KindDelete, DeleteDone: c.DeleteExtras(*m.Delete)}, nil
	}
	return nil, fmt.Errorf("engine: client: unknown request kind %q", m.Kind)
}

// Resolve answers a plan request: it chunks each candidate at req.Spec and
// matches the exact content IDs, merging consecutive request positions that
// map to consecutive bytes of one candidate into runs.
func (c *Client) Resolve(req plan.Request) (plan.Reply, error) {
	var rep plan.Reply
	if len(req.IDs) == 0 || len(req.Candidates) == 0 {
		return rep, nil
	}
	cands := req.Candidates
	if len(cands) > c.cfg.MaxCandidates {
		cands = cands[:c.cfg.MaxCandidates]
	}
	// Build the lookup over all candidates. A candidate that fails to open or
	// chunk is skipped; it cannot contribute to reuse.
	type loc struct {
		cand int32
		ref  chunkRef
	}
	lookup := make(map[hashid.ID]loc, 1024)
	for ci, cand := range cands {
		refs, err := c.chunkFile(cand, req.Spec)
		if err != nil {
			continue
		}
		for i := range refs {
			ref := refs[i]
			// Keep the first occurrence; any exact copy donates identical
			// bytes at a valid offset.
			if _, ok := lookup[ref.id]; !ok {
				lookup[ref.id] = loc{cand: int32(ci), ref: ref}
			}
		}
	}

	// Merge consecutive request IDs that map to consecutive bytes of the same
	// candidate into one run: one entry per matched region instead of one per
	// block keeps the plan reply small on the radio. The planner adds the
	// intervening block lengths to Off, so a run's Off is the source offset of
	// its first block.
	var (
		cur     *plan.Run
		curCand int32
		curNext int64
	)
	flush := func() {
		if cur != nil && cur.Count > 0 {
			rep.Runs = append(rep.Runs, *cur)
		}
		cur = nil
	}
	for i, id := range req.IDs {
		hit, ok := lookup[id]
		if !ok {
			flush()
			continue
		}
		if cur != nil && hit.cand == curCand && hit.ref.off == curNext {
			cur.Count++
			curNext += hit.ref.length
			continue
		}
		flush()
		cur = &plan.Run{Index: uint32(i), Count: 1, Src: cands[hit.cand], Off: hit.ref.off}
		curCand = hit.cand
		curNext = hit.ref.off + hit.ref.length
	}
	flush()
	return rep, nil
}

// chunkFile returns a candidate's blocks at spec, caching by (path,spec,mtime).
func (c *Client) chunkFile(rel string, spec chunker.Spec) ([]chunkRef, error) {
	abs, err := c.abs(rel)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, ErrBadPath
	}
	key := chunkKey{path: rel, fixed: spec.Fixed, avg: spec.Avg}
	c.mu.Lock()
	ci := c.cache[key]
	c.mu.Unlock()
	if ci != nil && ci.mtime == info.ModTime().UnixNano() && ci.size == info.Size() {
		return ci.blocks, nil
	}
	f, err := os.Open(abs)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	res, err := chunker.Read(f, spec)
	if err != nil {
		return nil, err
	}
	blocks := make([]chunkRef, len(res.Blocks))
	byID := make(map[hashid.ID][]int32, len(res.Blocks))
	for i, b := range res.Blocks {
		blocks[i] = chunkRef{off: b.Off, length: b.Len, id: b.ID}
		byID[b.ID] = append(byID[b.ID], int32(i))
	}
	ci = &chunkIndex{mtime: info.ModTime().UnixNano(), size: info.Size(), blocks: blocks, byID: byID}
	c.mu.Lock()
	c.cache[key] = ci
	c.mu.Unlock()
	return blocks, nil
}

// stageMeta is the persisted state of a partially staged file.
type stageMeta struct {
	Target    string      `json:"target"`
	SumHex    string      `json:"sum"`
	Size      int64       `json:"size"`
	Delivered []plan.Span `json:"delivered"`
	Updated   int64       `json:"updated"`
}

// stagePaths returns the part and meta paths for a target.
func (c *Client) stagePaths(target string) (part, meta string) {
	base := sanitizeName(strings.ReplaceAll(target, "/", "__"))
	return filepath.Join(c.stageDir(), base+".part"), filepath.Join(c.stageDir(), base+".meta")
}

// loadStage loads persisted stage state, returning false when absent or for a
// different target version.
func (c *Client) loadStage(target, sumHex string) (*stageMeta, bool) {
	_, metaPath := c.stagePaths(target)
	b, err := os.ReadFile(metaPath)
	if err != nil {
		return nil, false
	}
	var sm stageMeta
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&sm); err != nil {
		return nil, false
	}
	if sm.Target != target || sm.SumHex != sumHex {
		return nil, false
	}
	return &sm, true
}

func (c *Client) saveStage(target string, sm *stageMeta) error {
	_, metaPath := c.stagePaths(target)
	sm.Updated = time.Now().Unix()
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(sm); err != nil {
		return err
	}
	return writeFileAtomic(metaPath, b.Bytes())
}

// Stage prepares the staged copy for a target: it resets an incompatible
// stage, copies reuse pieces from local donors, and reports which new-byte
// ranges are already present and which reuse sources vanished.
func (c *Client) Stage(req StageRequest) (*StageReply, error) {
	c.stageMu.Lock()
	defer c.stageMu.Unlock()

	if _, err := cleanRel(req.Target); err != nil {
		return nil, err
	}
	part, _ := c.stagePaths(req.Target)
	sm, ok := c.loadStage(req.Target, req.SumHex)
	reset := false
	if !ok {
		// Different version (or none): start clean.
		reset = true
		sm = &stageMeta{Target: req.Target, SumHex: req.SumHex, Size: req.Size}
		if err := c.removeStageFiles(req.Target); err != nil {
			return nil, err
		}
	}
	f, err := os.OpenFile(part, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if err := f.Truncate(req.Size); err != nil {
		return nil, err
	}
	// Track delivered spans limited to valid new-byte ranges.
	delivered := normalizeSpans(sm.Delivered)
	var have, reuseOK, missing []plan.Span

	for _, pc := range req.Pieces {
		if pc.Kind != plan.Reuse || pc.Len <= 0 {
			continue
		}
		span := plan.Span{Start: pc.Start, Len: pc.Len}
		if err := c.copyReuse(f, pc); err != nil {
			missing = append(missing, span)
			continue
		}
		reuseOK = append(reuseOK, span)
	}
	// Have is the delivered set, minus any reuse ranges whose source vanished
	// (the hub will resend those).
	for _, s := range delivered {
		if s.Len <= 0 {
			continue
		}
		if withinAny(s, missing) {
			continue
		}
		have = append(have, s)
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	sm.Delivered = delivered
	if err := c.saveStage(req.Target, sm); err != nil {
		return nil, err
	}
	return &StageReply{
		StageID: sanitizeName(req.Target),
		Have:    have,
		ReuseOK: reuseOK,
		Missing: missing,
		Reset:   reset,
	}, nil
}

// copyReuse copies one reuse piece from a local donor into the staged file.
func (c *Client) copyReuse(dst *os.File, pc plan.Piece) error {
	srcAbs, err := c.abs(pc.SrcPath)
	if err != nil {
		return err
	}
	src, err := os.Open(srcAbs)
	if err != nil {
		return err
	}
	defer src.Close()
	if _, err := src.Seek(pc.SrcOff, io.SeekStart); err != nil {
		return err
	}
	if _, err := dst.Seek(pc.Start, io.SeekStart); err != nil {
		return err
	}
	n, err := io.CopyN(dst, src, pc.Len)
	if err != nil {
		return err
	}
	if n != pc.Len {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// removeStageFiles clears a target's part and meta.
func (c *Client) removeStageFiles(target string) error {
	part, meta := c.stagePaths(target)
	if err := os.Remove(part); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Remove(meta); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// WriteData writes one delivered batch into the staged file and persists the
// new delivered range so an interruption resumes without resending it.
func (c *Client) WriteData(d DataMessage) error {
	c.stageMu.Lock()
	defer c.stageMu.Unlock()
	part, _ := c.stagePaths(d.Target)
	f, err := os.OpenFile(part, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrNoStage, d.Target)
	}
	defer f.Close()
	if _, err := f.WriteAt(d.Bytes, d.Start); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	sm, ok := c.loadStage(d.Target, d.SumHex)
	if !ok {
		// A data message can arrive without a prior stage only if the hub is
		// broken; treat it as a protocol error so the hub fails the file.
		return fmt.Errorf("%w: %s", ErrNoStage, d.Target)
	}
	sm.Delivered = append(sm.Delivered, plan.Span{Start: d.Start, Len: int64(len(d.Bytes))})
	sm.Delivered = normalizeSpans(sm.Delivered)
	return c.saveStage(d.Target, sm)
}

// Commit verifies each staged file and renames the ones that match into place.
func (c *Client) Commit(req CommitRequest) *CommitReply {
	c.stageMu.Lock()
	defer c.stageMu.Unlock()
	rep := &CommitReply{}
	for _, cf := range req.Files {
		res := CommitResult{Target: cf.Target, SumHex: cf.SumHex}
		if err := c.commitOne(cf); err != nil {
			res.Err = err.Error()
		} else {
			res.OK = true
		}
		rep.Files = append(rep.Files, res)
	}
	return rep
}

func (c *Client) commitOne(cf CommitFile) error {
	part, _ := c.stagePaths(cf.Target)
	f, err := os.OpenFile(part, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrNoStage, cf.Target)
	}
	sum, n, herr := hashReader(f)
	if herr != nil {
		f.Close()
		return herr
	}
	if hexSum(sum) != cf.SumHex {
		f.Close()
		return fmt.Errorf("%w: %s: got %s want %s", ErrChecksum, cf.Target, hexSum(sum), cf.SumHex)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	dst, err := c.abs(cf.Target)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	// Remove any previous destination so rename is a replace on every OS.
	if err := os.Rename(part, dst); err != nil {
		return err
	}
	_, metaPath := c.stagePaths(cf.Target)
	_ = os.Remove(metaPath)
	c.mu.Lock()
	c.idx.Files[cf.Target] = fileMeta{Size: n, MTime: time.Now().UnixNano(), Sum: sum}
	c.dirty = true
	c.mu.Unlock()
	_ = c.saveIndex()
	return nil
}

// extrasScan lists every regular file under the root that is not the tool's
// own scratch space, ignoring the sync exclude rules. Extras must still be
// visible to the delete policy: a file the hub excludes is not a file the
// robot should keep forever.
func (c *Client) extrasScan() ([]LocalFile, error) {
	root := c.cfg.Root
	work := c.cfg.WorkDir
	var out []LocalFile
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if p == root {
			return nil
		}
		if d.IsDir() {
			if p == filepath.Clean(work) || underBase(p, work) || isScratchName(d.Name()) || isScratchDir(p, work) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || isScratchName(d.Name()) || strings.HasSuffix(d.Name(), ".synctmp") {
			return nil
		}
		rel, rerr := relSlash(root, p)
		if rerr != nil {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		out = append(out, LocalFile{Path: rel, Size: info.Size(), ModTime: info.ModTime()})
		return nil
	})
	return out, err
}

// DeleteExtras removes local files outside req.Keep. It is a no-op unless the
// client's DeleteExtras policy is on; the hub also only sends this message
// when its own policy is on.
func (c *Client) DeleteExtras(req DeleteRequest) *DeleteReply {
	rep := &DeleteReply{}
	if !c.cfg.DeleteExtras {
		return rep
	}
	keep := make(map[string]bool, len(req.Keep))
	for _, p := range req.Keep {
		keep[p] = true
	}
	var deletable *globSet
	if len(c.cfg.DeletableGlobs) > 0 {
		g, err := newGlobSet(c.cfg.DeletableGlobs)
		if err != nil {
			rep.Err = err.Error()
			return rep
		}
		deletable = g
	}
	files, err := c.extrasScan()
	if err != nil {
		rep.Err = err.Error()
		return rep
	}
	for _, f := range files {
		if keep[f.Path] {
			continue
		}
		if deletable != nil && !deletable.Match(f.Path) {
			continue
		}
		abs, aerr := c.abs(f.Path)
		if aerr != nil {
			continue
		}
		if err := os.Remove(abs); err != nil {
			continue
		}
		rep.Removed = append(rep.Removed, f.Path)
		c.mu.Lock()
		delete(c.idx.Files, f.Path)
		c.dirty = true
		c.mu.Unlock()
	}
	sort.Strings(rep.Removed)
	_ = c.saveIndex()
	return rep
}

// ReuseChunk copies a range from a donor file into dst. It is the primitive
// behind reuse pieces and is exposed for tests and tools.
func (c *Client) ReuseChunk(srcPath string, srcOff, length int64, dst *os.File) error {
	return c.copyReuse(dst, plan.Piece{Kind: plan.Reuse, SrcPath: srcPath, SrcOff: srcOff, Len: length})
}

// Install copies srcPath@srcOff length bytes into dst (an already-positioned
// file). It is the standalone form of ReuseChunk used by tools.
func (c *Client) Install(srcPath string, srcOff, length int64, dst *os.File) error {
	return c.ReuseChunk(srcPath, srcOff, length, dst)
}

// ReceivedRanges returns the new-byte ranges already delivered for a target,
// for resume inspection and tests. An unknown target returns nil.
func (c *Client) ReceivedRanges(target string) []plan.Span {
	c.stageMu.Lock()
	defer c.stageMu.Unlock()
	_, metaPath := c.stagePaths(target)
	b, err := os.ReadFile(metaPath)
	if err != nil {
		return nil
	}
	var sm stageMeta
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&sm); err != nil {
		return nil
	}
	return append([]plan.Span(nil), sm.Delivered...)
}

// HaveBlocks reports which of ids are present in any local file at the given
// spec. It is the exact-content sibling of the old inventory push and is kept
// for tools; the plan protocol does not need it.
func (c *Client) HaveBlocks(spec chunker.Spec, ids []hashid.ID) []bool {
	out := make([]bool, len(ids))
	files, err := c.Scan()
	if err != nil {
		return out
	}
	have := map[hashid.ID]bool{}
	for _, f := range files {
		refs, cerr := c.chunkFile(f.Path, spec)
		if cerr != nil {
			continue
		}
		for _, r := range refs {
			have[r.id] = true
		}
	}
	for i, id := range ids {
		out[i] = have[id]
	}
	return out
}

// withinAny reports whether span is fully inside any of ranges.
func withinAny(s plan.Span, ranges []plan.Span) bool {
	for _, r := range ranges {
		if s.Start >= r.Start && s.Start+s.Len <= r.Start+r.Len {
			return true
		}
	}
	return false
}

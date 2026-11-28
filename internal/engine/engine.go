package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"

	"tunnel-sync/internal/plan"
	"tunnel-sync/internal/simnet"
)

// Sync runs one sync of a robot: inventory exchange, per-file planning, then
// staged execution and a single commit. A robot with no link, or no peer, can
// still be compared; Sync returns ErrNoLink / ErrNoPeer in that case.
//
// Sync is safe to call concurrently for different robots. For a single robot
// it serialises on a per-robot run lock so two UI clicks cannot interleave.
func (h *Hub) Sync(ctx context.Context, robot string) (*RobotReport, error) {
	link := h.Link(robot)
	if link == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoLink, robot)
	}
	peer, ok := h.peer(robot)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNoPeer, robot)
	}
	unlock, err := h.lockRobot(ctx, robot)
	if err != nil {
		return nil, err
	}
	defer unlock()

	rep := h.newReport(robot)
	h.setLive(robot, func(lv *RobotLive) {
		lv.Running = true
		lv.Done = false
		lv.Error = ""
		lv.Since = rep.StartedAt
		lv.Files = map[string]FileReport{}
	})

	err = h.syncOnce(ctx, robot, link, peer, rep)
	if err != nil {
		rep.Errors = append(rep.Errors, err.Error())
		h.setLive(robot, func(lv *RobotLive) { lv.Error = err.Error() })
	}
	h.finishReport(rep)
	h.storeReport(rep)
	if err != nil {
		return rep, err
	}
	return rep, nil
}

// RunOnce is Sync, named for the CLI.
func (h *Hub) RunOnce(ctx context.Context, robot string) (*RobotReport, error) {
	return h.Sync(ctx, robot)
}

// waitIfPaused holds a run at a file boundary while the hub is paused, so a
// run started (or already running) while paused simply stops making progress
// instead of spinning. It returns ctx.Err() if the run is cancelled while
// waiting.
func (h *Hub) waitIfPaused(ctx context.Context) error {
	for {
		h.mu.RLock()
		paused, ch := h.paused, h.pauseCh
		h.mu.RUnlock()
		if !paused {
			return nil
		}
		if ch == nil {
			// A pause that did not create a channel: poll.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(25 * time.Millisecond):
			}
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// publishLive records the current best-known state of a file for the UI. The
// report is not committed to h.reports until the run ends, but the dashboard
// has to draw progress while megabytes crawl over the radio.
func beforeSize(invByPath map[string]*FileIndex, rel string) int64 {
	if fi := invByPath[rel]; fi != nil {
		return fi.Size
	}
	return 0
}

func (h *Hub) publishLive(robot string, fr FileReport) {
	h.setLive(robot, func(lv *RobotLive) {
		lv.Files[fr.Path] = fr
	})
}

// runLocks serialise Sync per robot.
type runLocks struct {
	mu sync.Mutex
	m  map[string]chan struct{}
}

func (h *Hub) lockRobot(ctx context.Context, robot string) (func(), error) {
	h.mu.Lock()
	lk := h.locks
	h.mu.Unlock()
	if lk == nil {
		lk = newRunLocks()
		h.mu.Lock()
		if h.locks == nil {
			h.locks = lk
		} else {
			lk = h.locks
		}
		h.mu.Unlock()
	}
	lk.mu.Lock()
	ch := lk.m[robot]
	if ch == nil {
		ch = make(chan struct{}, 1)
		lk.m[robot] = ch
	}
	lk.mu.Unlock()
	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
		return func() {}, ctx.Err()
	}
}

func newRunLocks() *runLocks { return &runLocks{m: map[string]chan struct{}{}} }

// newReport builds an empty run report.
func (h *Hub) newReport(robot string) *RobotReport {
	return &RobotReport{Robot: robot, StartedAt: time.Now()}
}

// finishReport computes totals and duration.
func (h *Hub) finishReport(rep *RobotReport) {
	rep.Finished = time.Now()
	rep.Duration = float64(rep.Finished.Sub(rep.StartedAt)) / float64(time.Millisecond)
	var t Totals
	for _, f := range rep.Files {
		t.TransferBytes += f.BytesSent
		t.MetaBytes += f.MetaBytes
		t.DataBytes += f.DataBytes
		t.ReusedBytes += f.ReusedBytes
		switch f.Action {
		case ActionUpdated, ActionRestored:
			t.FullBytes += f.AfterSize
			t.FilesChanged++
		case ActionUpToDate:
			t.FilesSame++
		case ActionRemoved:
			t.FilesRemoved++
		case ActionFailed:
			t.FilesFailed++
		}
	}
	if t.FullBytes > 0 {
		t.Savings = 1 - float64(t.TransferBytes)/float64(t.FullBytes)
		if t.Savings < -1 {
			t.Savings = -1
		}
		if t.Savings > 1 {
			t.Savings = 1
		}
	}
	rep.Totals = t
}

// sourceEntry is one hub file the run will consider, with its authoritative
// hash computed once.
type sourceEntry struct {
	rel  string
	size int64
	sum  [32]byte
}

// sumHex renders the source hash.
func (s sourceEntry) sumHex() string { return hexSum(s.sum) }

// filePlan ties a hub source to its computed plan and staging decision.
type filePlan struct {
	src      sourceEntry
	plan     *plan.Plan
	reuse    bool // file is unchanged and already on the robot
	skipped  bool
	err      string
	metaByte int64
	planMs   float64
	retries  int
	lost     int
	before   *FileIndex
}

// syncOnce is the body of a run.
func (h *Hub) syncOnce(ctx context.Context, robot string, link *simnet.Link, peer peerFunc, rep *RobotReport) error {
	// 1. Inventory: one metered exchange, cached for the whole run.
	inv, invMeta, invRetries, invLost, err := h.fetchInventory(ctx, robot, link, peer)
	if err != nil {
		return err
	}
	h.SetClientInventory(robot, inv)
	invByPath := map[string]*FileIndex{}
	for i := range inv.Files {
		invByPath[inv.Files[i].Path] = &inv.Files[i]
	}

	// 2. Scan the hub and hash every file once.
	files, err := h.Scan()
	if err != nil {
		return err
	}
	srcs := make([]sourceEntry, 0, len(files))
	for _, f := range files {
		sum, n, herr := h.hashSource(f.Path)
		if herr != nil {
			h.errs.Add(fmt.Sprintf("%s: %s", f.Path, herr))
			continue
		}
		srcs = append(srcs, sourceEntry{rel: f.Path, size: n, sum: sum})
	}
	sort.Slice(srcs, func(i, j int) bool { return srcs[i].rel < srcs[j].rel })

	// 3. Freeze the candidate set: every robot file that could donate bytes to
	// any target, filtered by size similarity and capped. Planning each target
	// against the same in-memory snapshot keeps robot offsets valid.
	snap := h.candidateSnapshot(srcs, inv)

	// 4. Plan every changed file before touching the robot. This phase only
	// reads hub bytes and issues plan.Requests over the link. If the hub is
	// paused, files are reported as skipped without planning.
	plans := make([]*filePlan, 0, len(srcs))
	byPath := map[string]*filePlan{}
	for _, src := range srcs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if h.Paused() {
			fp := &filePlan{src: src, skipped: true}
			plans = append(plans, fp)
			byPath[fp.src.rel] = fp
			sk := h.skippedReport(fp)
			rep.Files = append(rep.Files, sk)
			h.publishLive(robot, sk)
			continue
		}
		h.publishLive(robot, FileReport{Path: src.rel, Status: StatusPlanning, Action: ActionPending, AfterSize: src.size, BeforeSize: beforeSize(invByPath, src.rel)})
		fp := h.planFile(ctx, robot, link, peer, src, invByPath, snap)
		plans = append(plans, fp)
		byPath[fp.src.rel] = fp
		if fp.err != "" {
			rep.Files = append(rep.Files, h.failureReport(fp))
			continue
		}
		if fp.reuse {
			up := h.uptoDateReport(fp)
			rep.Files = append(rep.Files, up)
			h.publishLive(robot, up)
		}
	}
	// 5. Stage and send data for each changed file. Bytes already delivered in
	// an interrupted run are skipped using the StageReply.
	commitList := make([]CommitFile, 0, len(plans))
	for _, fp := range plans {
		if fp.err != "" || fp.reuse || fp.skipped {
			continue
		}
		if h.Paused() {
			fp.skipped = true
			sk := h.skippedReport(fp)
			rep.Files = append(rep.Files, sk)
			h.publishLive(robot, sk)
			continue
		}
		fr := h.transferPlanned(ctx, robot, link, peer, fp)
		rep.Files = append(rep.Files, fr)
		h.publishLive(robot, fr)
		if fr.Status != StatusOK {
			continue
		}
		commitList = append(commitList, CommitFile{Target: fp.src.rel, SumHex: fp.src.sumHex()})
	}

	// 6. Delete extras when configured. Staging already copied any reused
	// bytes, so it is safe to remove the donors now.
	var ctrlMeta int64
	if h.cfg.DeleteExtras {
		keep := make([]string, 0, len(srcs))
		for _, s := range srcs {
			keep = append(keep, s.rel)
		}
		removed, dn, rerr := h.sendDelete(ctx, link, peer, keep)
		ctrlMeta += dn
		if rerr != nil {
			rep.Errors = append(rep.Errors, "delete: "+rerr.Error())
		}
		for _, p := range removed {
			rep.Files = append(rep.Files, FileReport{Path: p, Action: ActionRemoved, Status: StatusOK, Segments: []Segment{}})
		}
	}

	// 7. Commit everything staged in one exchange.
	if len(commitList) > 0 {
		results, cn, cerr := h.sendCommit(ctx, link, peer, commitList)
		ctrlMeta += cn
		if cerr != nil {
			rep.Errors = append(rep.Errors, "commit: "+cerr.Error())
		}
		applied := map[string]CommitResult{}
		for _, r := range results {
			applied[r.Target] = r
		}
		for i := range rep.Files {
			f := &rep.Files[i]
			if f.Action == ActionRemoved || f.Action == ActionUpToDate || f.Action == ActionFailed {
				continue
			}
			res, ok := applied[f.Path]
			if !ok {
				continue
			}
			if !res.OK {
				f.Status = StatusFailed
				f.Action = ActionFailed
				f.Err = res.Err
				continue
			}
			if f.BeforeSize == 0 && f.BeforeHash == "" {
				f.Action = ActionRestored
			}
			_ = h.pend.reset(robot, res.Target)
		}
		for _, cf := range commitList {
			if _, ok := applied[cf.Target]; ok {
				continue
			}
			f := byPath[cf.Target]
			if f == nil {
				continue
			}
			rep.Files = append(rep.Files, FileReport{Path: cf.Target, Action: ActionFailed, Status: StatusFailed, Err: "commit result missing"})
		}
	}

	// 8. Fill in before-sizes from the robot inventory and apportion the
	// inventory and control exchanges across the files that changed.
	h.completeReport(rep, invByPath)
	h.apportionMeta(rep, invMeta+ctrlMeta)
	rep.Retries = invRetries
	rep.PacketsLost = invLost
	// Persist the hash cache so a restart avoids re-reading unchanged files.
	_ = h.hashCache.flush()
	return nil
}

// hashSource lives in hashcache.go: it reuses the stats cache when the file's
// size and mtime are unchanged.

// Candidate is one robot-local donor file considered for reuse.
type Candidate struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SumHex string `json:"sum,omitempty"`
}

// candidateSnapshot builds the frozen donor list for the run: robot files
// matching an extra glob whose size is within 50%..200% of at least one target,
// ranked by size similarity and capped at cfg.MaxCandidates.
func (h *Hub) candidateSnapshot(srcs []sourceEntry, inv *Inventory) []Candidate {
	globs, err := newGlobSet(h.cfg.ExtraTryGlob)
	if err != nil {
		return nil
	}
	sizes := make([]int64, 0, len(srcs))
	for _, s := range srcs {
		sizes = append(sizes, s.size)
	}
	type scored struct {
		c     Candidate
		score float64
	}
	var scoreds []scored
	for _, f := range inv.Files {
		if !globs.Match(f.Path) {
			continue
		}
		best := 0.0
		for _, s := range sizes {
			if s == 0 || f.Size == 0 {
				continue
			}
			ratio := float64(f.Size) / float64(s)
			if ratio >= 0.5 && ratio <= 2.0 {
				d := ratio
				if d < 1 {
					d = 1 / d
				}
				if best == 0 || d < best {
					best = d
				}
			}
		}
		if best == 0 {
			continue
		}
		scoreds = append(scoreds, scored{c: Candidate{Path: f.Path, Size: f.Size, SumHex: f.SumHex()}, score: best})
	}
	sort.Slice(scoreds, func(i, j int) bool {
		if scoreds[i].score != scoreds[j].score {
			return scoreds[i].score < scoreds[j].score
		}
		return scoreds[i].c.Path < scoreds[j].c.Path
	})
	if len(scoreds) > h.cfg.MaxCandidates {
		scoreds = scoreds[:h.cfg.MaxCandidates]
	}
	out := make([]Candidate, len(scoreds))
	for i, s := range scoreds {
		out[i] = s.c
	}
	return out
}

// planFile builds one file's plan, short-circuiting an unchanged target and
// attaching the candidate list (target first, then donors).
func (h *Hub) planFile(ctx context.Context, robot string, link *simnet.Link, peer peerFunc, src sourceEntry, invByPath map[string]*FileIndex, snap []Candidate) *filePlan {
	fp := &filePlan{src: src, before: invByPath[src.rel]}
	if fi := invByPath[src.rel]; fi != nil && fi.Size == src.size && fi.Sum == src.sum {
		fp.reuse = true
		fp.plan = &plan.Plan{Target: src.rel, Size: src.size, Sum: src.sum, SumHex: src.sumHex(), Stats: plan.Stats{ReusedBytes: src.size}}
		return fp
	}
	f, err := h.openHubFile(src.rel)
	if err != nil {
		fp.err = err.Error()
		return fp
	}
	defer f.Close()

	cands := h.planCandidates(src, snap)
	oracle := &linkOracle{hub: h, link: link, peer: peer, retries: &fp.retries, lost: &fp.lost}
	start := time.Now()
	p, perr := plan.Build(ctx, f, src.size, src.rel, cands, h.planOptions(src.size), oracle)
	fp.planMs = float64(time.Since(start)) / float64(time.Millisecond)
	fp.metaByte = oracle.metaBytes
	if perr != nil {
		fp.err = perr.Error()
		fp.plan = &plan.Plan{Target: src.rel, Size: src.size, Sum: src.sum, SumHex: src.sumHex()}
		return fp
	}
	// The plan hashes the target itself; use the run's snapshot checksum so
	// every component agrees on the version being sent.
	p.Sum = src.sum
	p.SumHex = src.sumHex()
	fp.plan = p
	return fp
}

// planOptions is the plan configuration for a file size.
func (h *Hub) planOptions(size int64) plan.Options {
	o := Options{Spec: h.cfg.Spec, UseAuto: h.cfg.UseAuto, Batch: h.cfg.Batch}
	return o.planOptions(size)
}

// planCandidates orders the target itself first (so same-path reuse wins),
// then the frozen donors, and de-duplicates.
func (h *Hub) planCandidates(src sourceEntry, snap []Candidate) []string {
	out := make([]string, 0, len(snap)+1)
	seen := map[string]bool{}
	out = append(out, src.rel)
	seen[src.rel] = true
	for _, c := range snap {
		if seen[c.Path] {
			continue
		}
		seen[c.Path] = true
		out = append(out, c.Path)
	}
	return out
}

// linkOracle is the plan.Oracle backed by the radio: each Resolve is one
// metered request/reply exchange with the robot, retried on loss, and its
// bytes are attributed to the current file's MetaBytes.
type linkOracle struct {
	hub  *Hub
	link *simnet.Link
	peer peerFunc

	retries *int
	lost    *int

	metaBytes int64
}

// Resolve implements plan.Oracle.
func (o *linkOracle) Resolve(ctx context.Context, req plan.Request) (plan.Reply, error) {
	if o.link == nil {
		return plan.Reply{}, ErrNoLink
	}
	msg := &Message{Kind: KindResolve, Resolve: &req}
	rep, n, err := o.hub.pushCall(ctx, o.link, o.peer, "", msg, req.Candidates, o.retries, o.lost)
	if err != nil {
		return plan.Reply{}, err
	}
	o.metaBytes += n
	if rep.Runs == nil {
		return plan.Reply{}, nil
	}
	return *rep.Runs, nil
}

// fetchInventory asks the robot for its file list.
func (h *Hub) fetchInventory(ctx context.Context, robot string, link *simnet.Link, peer peerFunc) (*Inventory, int64, int, int, error) {
	var retries, lost int
	rep, n, err := h.pushCall(ctx, link, peer, robot, &Message{Kind: KindInventory}, nil, &retries, &lost)
	if err != nil {
		return nil, n, retries, lost, err
	}
	if rep.Inventory == nil {
		return nil, n, retries, lost, errors.New("engine: empty inventory reply")
	}
	if rep.Inventory.Err != "" {
		return nil, n, retries, lost, errors.New(rep.Inventory.Err)
	}
	return rep.Inventory, n, retries, lost, nil
}

// sendDelete asks the robot to remove extras outside keep. n is the exact
// bytes the exchange cost.
func (h *Hub) sendDelete(ctx context.Context, link *simnet.Link, peer peerFunc, keep []string) (removed []string, n int64, err error) {
	var retries, lost int
	rep, n, err := h.pushCall(ctx, link, peer, "", &Message{Kind: KindDelete, Delete: &DeleteRequest{Keep: keep}}, nil, &retries, &lost)
	if err != nil {
		return nil, n, err
	}
	if rep.DeleteDone == nil {
		return nil, n, nil
	}
	if rep.DeleteDone.Err != "" {
		return rep.DeleteDone.Removed, n, errors.New(rep.DeleteDone.Err)
	}
	return rep.DeleteDone.Removed, n, nil
}

// sendCommit asks the robot to verify and rename all staged files. n is the
// exact bytes the exchange cost.
func (h *Hub) sendCommit(ctx context.Context, link *simnet.Link, peer peerFunc, files []CommitFile) ([]CommitResult, int64, error) {
	var retries, lost int
	rep, n, err := h.pushCall(ctx, link, peer, "", &Message{Kind: KindCommit, Commit: &CommitRequest{Files: files}}, nil, &retries, &lost)
	if err != nil {
		return nil, n, err
	}
	if rep.CommitDone == nil {
		return nil, n, nil
	}
	if rep.CommitDone.Err != "" && len(rep.CommitDone.Files) == 0 {
		return nil, n, errors.New(rep.CommitDone.Err)
	}
	return rep.CommitDone.Files, n, nil
}

// transferPlanned stages one file, sends its new bytes in ChunkBatch-sized
// messages, and reports what it cost. It never commits; the commit is global.
func (h *Hub) transferPlanned(ctx context.Context, robot string, link *simnet.Link, peer peerFunc, fp *filePlan) FileReport {
	fr := FileReport{
		Path:        fp.src.rel,
		Action:      ActionUpdated,
		AfterSize:   fp.src.size,
		AfterHash:   fp.src.sumHex(),
		Status:      StatusOK,
		ReusedBytes: fp.plan.Stats.ReusedBytes,
		NewBytes:    fp.plan.Stats.NewBytes,
		MetaBytes:   fp.metaByte,
		Levels:      fp.plan.Stats.Levels,
		SumHex:      fp.src.sumHex(),
		Verbatim:    fp.plan.Stats.NewBytes == 0,
		Timing:      Timing{PlanMs: fp.planMs},
	}
	if fp.before != nil {
		fr.BeforeSize = fp.before.Size
		fr.BeforeHash = fp.before.SumHex()
	}

	// Stage: copy reuse pieces and tell the hub which new-byte ranges the
	// robot already has from an interrupted run.
	stageStart := time.Now()
	rep, n, err := h.pushCall(ctx, link, peer, robot, &Message{Kind: KindStage, Stage: &StageRequest{
		Target: fp.src.rel,
		Size:   fp.src.size,
		SumHex: fp.src.sumHex(),
		Pieces: fp.plan.Pieces,
	}}, nil, &fp.retries, &fp.lost)
	fr.MetaBytes += n
	fr.Timing.ManifestMs = float64(time.Since(stageStart)) / float64(time.Millisecond)
	if err != nil {
		return h.failReport(fr, fp, "stage: "+err.Error())
	}
	if rep.StageReply == nil {
		return h.failReport(fr, fp, "stage: empty reply")
	}
	sr := rep.StageReply
	if sr.Err != "" {
		return h.failReport(fr, fp, "stage: "+sr.Err)
	}

	// StageReply.Have is authoritative: it is computed from the staged file
	// actually on the robot, so only those exact ranges may be skipped.
	have := mergeSpans(toSpanPairs(sr.Have))
	haveSpans := make([]plan.Span, len(have))
	for i, s := range have {
		haveSpans[i] = plan.Span{Start: s.start, Len: s.length}
	}

	// Ranges to send: the plan's new spans plus any reuse range whose source
	// disappeared on the robot (the robot reported it Missing).
	ranges := append([]plan.Span(nil), fp.plan.NewSpans()...)
	ranges = append(ranges, sr.Missing...)
	ranges = normalizeSpans(ranges)

	f, err := h.openHubFile(fp.src.rel)
	if err != nil {
		return h.failReport(fr, fp, err.Error())
	}
	defer f.Close()

	dataStart := time.Now()
	var done []plan.Span
	for _, span := range ranges {
		for _, part := range subtractSpans(span.Start, span.Len, haveSpans) {
			if err := h.sendRange(ctx, robot, link, peer, fp, f, part, &fr, &done); err != nil {
				_ = h.pend.put(robot, fp.src.rel, pendingFile{SumHex: fp.src.sumHex(), Size: fp.src.size, Done: done, ReusedBytes: fp.plan.Stats.ReusedBytes})
				return h.failReport(fr, fp, err.Error())
			}
		}
	}
	fr.Timing.TransferMs = float64(time.Since(dataStart)) / float64(time.Millisecond)
	fr.Timing.VerifyMs = 0
	fr.BytesSent = fr.MetaBytes + fr.DataBytes
	fr.Retries = fp.retries
	fr.PacketsLost = fp.lost
	// Reuse ranges the robot could not honour became hub bytes: account them
	// honestly so NewBytes matches DataBytes minus what an earlier run already
	// delivered.
	if len(sr.Missing) > 0 {
		var miss int64
		for _, m := range sr.Missing {
			miss += m.Len
		}
		fr.NewBytes += miss
		if fr.ReusedBytes >= miss {
			fr.ReusedBytes -= miss
		} else {
			fr.ReusedBytes = 0
		}
	}
	fr.Segments = buildSegments(fp.plan, fp.src.size, h.clientRoot(robot), sr.Missing)
	_ = h.pend.put(robot, fp.src.rel, pendingFile{SumHex: fp.src.sumHex(), Size: fp.src.size, Done: done, ReusedBytes: fp.plan.Stats.ReusedBytes})
	return fr
}

// clientRoot returns the robot root reported by the last inventory, used to
// render absolute paths in exec segments.
func (h *Hub) clientRoot(robot string) string {
	inv := h.ClientInventory(robot)
	if inv == nil {
		return ""
	}
	return inv.Root
}

// sendRange streams one [start,end) range of the hub file to the robot in
// ChunkBatch pieces. Each piece is one metered Data exchange; the delivered
// range is appended to done.
func (h *Hub) sendRange(ctx context.Context, robot string, link *simnet.Link, peer peerFunc, fp *filePlan, f *os.File, part plan.Span, fr *FileReport, done *[]plan.Span) error {
	if part.Len <= 0 {
		return nil
	}
	off := part.Start
	end := part.Start + part.Len
	for off < end {
		if err := ctx.Err(); err != nil {
			return err
		}
		want := h.cfg.ChunkBatch
		if want > end-off {
			want = end - off
		}
		b := make([]byte, want)
		if _, err := f.ReadAt(b, off); err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("read %s@%d: %w", fp.src.rel, off, err)
		}
		msg := &Message{Kind: KindData, Data: &DataMessage{
			Target: fp.src.rel,
			SumHex: fp.src.sumHex(),
			Start:  off,
			Bytes:  b,
		}}
		rep, n, err := h.pushCall(ctx, link, peer, robot, msg, nil, &fp.retries, &fp.lost)
		// n is the exact bytes the link charged for this exchange, including
		// the ack reply and any retransmission. Split it into payload and
		// framing; a lost message is charged twice, so cap the framing share
		// at n-payload (never negative).
		fr.DataBytes += int64(len(b))
		meta := n - int64(len(b))
		if meta < 0 {
			meta = 0
		}
		fr.MetaBytes += meta
		if err != nil {
			return fmt.Errorf("data %s@%d: %w", fp.src.rel, off, err)
		}
		if rep.Ack != nil && !rep.Ack.OK {
			return fmt.Errorf("data %s@%d: %s", fp.src.rel, off, rep.Ack.Err)
		}
		*done = append(*done, plan.Span{Start: off, Len: want})
		fr.BytesSent = fr.MetaBytes + fr.DataBytes
		// Publish progress so the bar grows and the speed meter has a file
		// to attribute it to.
		h.setLive(robot, func(lv *RobotLive) { lv.Files[fr.Path] = *fr; lv.Current = fr.Path })
		// Persist progress after every batch: this is the resume point.
		_ = h.pend.put(robot, fp.src.rel, pendingFile{
			SumHex: fp.src.sumHex(), Size: fp.src.size,
			Done: append([]plan.Span(nil), *done...), ReusedBytes: fp.plan.Stats.ReusedBytes,
		})
		off += want
	}
	return nil
}

// failReport turns a FileReport into a failed one.
func (h *Hub) failReport(fr FileReport, fp *filePlan, msg string) FileReport {
	fr.Status = StatusFailed
	fr.Action = ActionFailed
	fr.Err = msg
	fr.BytesSent = fr.MetaBytes + fr.DataBytes
	fr.Retries = fp.retries
	fr.PacketsLost = fp.lost
	if fp.plan != nil {
		fr.Segments = buildSegments(fp.plan, fp.src.size, h.clientRoot(""), nil)
	}
	return fr
}

// uptoDateReport reports an unchanged file: it cost only its inventory entry,
// which is apportioned at run level, so the file itself is 0 bytes.
func (h *Hub) uptoDateReport(fp *filePlan) FileReport {
	hash := fp.src.sumHex()
	var segs []Segment
	if fp.src.size > 0 {
		segs = []Segment{{Kind: SegMatch, Start: 0, End: fp.src.size, SourceOff: 0, Bytes: fp.src.size}}
	}
	return FileReport{
		Path:        fp.src.rel,
		Action:      ActionUpToDate,
		BeforeSize:  fp.src.size,
		AfterSize:   fp.src.size,
		BeforeHash:  hash,
		AfterHash:   hash,
		Status:      StatusOK,
		ReusedBytes: fp.src.size,
		Verbatim:    true,
		Segments:    segs,
		SumHex:      hash,
	}
}

// skippedReport reports a file the caller paused before transferring.
func (h *Hub) skippedReport(fp *filePlan) FileReport {
	var segs []Segment
	if fp.src.size > 0 {
		segs = []Segment{{Kind: SegSkip, Start: 0, End: fp.src.size, Bytes: fp.src.size, SourceOff: -1}}
	}
	return FileReport{
		Path:      fp.src.rel,
		Action:    ActionSkipped,
		AfterSize: fp.src.size,
		AfterHash: fp.src.sumHex(),
		Status:    StatusSkipped,
		Err:       "paused",
		Segments:  segs,
		SumHex:    fp.src.sumHex(),
	}
}

// failureReport reports a file whose plan failed.
func (h *Hub) failureReport(fp *filePlan) FileReport {
	return FileReport{
		Path:        fp.src.rel,
		Action:      ActionFailed,
		AfterSize:   fp.src.size,
		AfterHash:   fp.src.sumHex(),
		Status:      StatusFailed,
		Err:         fp.err,
		SumHex:      fp.src.sumHex(),
		Retries:     fp.retries,
		PacketsLost: fp.lost,
	}
}

// buildSegments converts a plan into the UI's tiled segment list. Reuse from
// the same path is "match"; reuse from another robot file is an "exec" dd
// command; hub bytes are "new". missing lists reuse ranges whose source had
// vanished on the robot; those were actually sent and are shown as "new".
// Segments tile [0,size) exactly once.
func buildSegments(p *plan.Plan, size int64, robotRoot string, missing []plan.Span) []Segment {
	if p == nil {
		return nil
	}
	missingSpans := normalizeSpans(missing)
	out := make([]Segment, 0, len(p.Pieces))
	for _, pc := range p.Pieces {
		if pc.Len <= 0 {
			continue
		}
		seg := Segment{Start: pc.Start, End: pc.Start + pc.Len, Bytes: pc.Len, Level: pc.Level}
		switch {
		case pc.Kind == plan.Reuse && withinAny(plan.Span{Start: pc.Start, Len: pc.Len}, missingSpans):
			seg.Kind = SegNew
			seg.SourceOff = -1
		case pc.Kind == plan.Reuse && pc.SrcPath != "" && pc.SrcPath == p.Target:
			seg.Kind = SegMatch
			seg.SourceOff = pc.SrcOff
		case pc.Kind == plan.Reuse:
			seg.Kind = SegExec
			seg.SourceOff = pc.SrcOff
			seg.SourceFile = pc.SrcPath
			seg.Exec = ddCommand(robotRoot, pc.SrcPath, pc.SrcOff, pc.Len, p.Target)
		default:
			seg.Kind = SegNew
			seg.SourceOff = -1
		}
		out = append(out, seg)
	}
	// Fill any uncovered range (should not happen) so the bar always tiles.
	return coverSegments(out, size)
}

// coverSegments inserts skip segments for gaps and trims overlaps so the list
// is sorted and covers [0,size) once.
func coverSegments(in []Segment, size int64) []Segment {
	sort.Slice(in, func(i, j int) bool { return in[i].Start < in[j].Start })
	out := make([]Segment, 0, len(in)+2)
	cursor := int64(0)
	for _, s := range in {
		if s.Start > cursor {
			out = append(out, Segment{Kind: SegSkip, Start: cursor, End: s.Start, Bytes: s.Start - cursor, SourceOff: -1})
			cursor = s.Start
		}
		if s.Start < cursor {
			if s.End <= cursor {
				continue
			}
			delta := cursor - s.Start
			s.Start = cursor
			s.Bytes = s.End - s.Start
			if s.SourceOff >= 0 {
				s.SourceOff += delta
			}
		}
		out = append(out, s)
		cursor = s.End
	}
	if cursor < size {
		out = append(out, Segment{Kind: SegSkip, Start: cursor, End: size, Bytes: size - cursor, SourceOff: -1})
	}
	return out
}

// ddCommand renders the robot-side copy command shown in an exec segment.
func ddCommand(root, src string, srcOff, length int64, target string) string {
	srcAbs := src
	dstAbs := target
	if root != "" {
		srcAbs = joinRel(root, src)
		dstAbs = joinRel(root, target)
	}
	return fmt.Sprintf("exec:dd if=%s bs=%d skip=%d count=1 >> %s", srcAbs, length, srcOff, dstAbs)
}

// completeReport fills before-sizes from the robot inventory.
func (h *Hub) completeReport(rep *RobotReport, invByPath map[string]*FileIndex) {
	seen := map[string]bool{}
	for i := range rep.Files {
		f := &rep.Files[i]
		if seen[f.Path] {
			continue
		}
		seen[f.Path] = true
		if fi := invByPath[f.Path]; fi != nil && f.BeforeSize == 0 && f.BeforeHash == "" {
			f.BeforeSize = fi.Size
			f.BeforeHash = fi.SumHex()
		}
	}
	sort.SliceStable(rep.Files, func(i, j int) bool { return rep.Files[i].Path < rep.Files[j].Path })
}

// apportionMeta adds a run-level exchange cost (inventory, delete, commit) to
// each file in proportion to its path length, so BytesSent totals equal the
// radio meter. Every charged byte is attributed to exactly one file.
func (h *Hub) apportionMeta(rep *RobotReport, meta int64) {
	if meta <= 0 || len(rep.Files) == 0 {
		return
	}
	var total int64
	for i := range rep.Files {
		total += int64(len(rep.Files[i].Path) + 1)
	}
	if total == 0 {
		return
	}
	var given int64
	for i := range rep.Files {
		f := &rep.Files[i]
		share := meta * int64(len(f.Path)+1) / total
		if i == len(rep.Files)-1 {
			// The rounding remainder goes to the final file so the run's
			// report totals equal the radio meter exactly.
			share = meta - given
		}
		given += share
		f.MetaBytes += share
		f.BytesSent += share
	}
}

// PlanDiff is the compare-only mode (requirement 4): it computes each hub
// file's plan against the robot without sending any file data, and reports
// which files differ and how many bytes a transfer would move. Only plan
// resolve messages (metadata) cross the link.
func (h *Hub) PlanDiff(ctx context.Context, robot string) (*DiffResult, error) {
	return h.planDiff(ctx, robot, false)
}

// PlanDiffFast is PlanDiff without reuse estimation: it uses an oracle that
// resolves nothing, so the radio carries only the inventory. It is the cheap
// "which files differ, and how big are they" query.
func (h *Hub) PlanDiffFast(ctx context.Context, robot string) (*DiffResult, error) {
	return h.planDiff(ctx, robot, true)
}

func (h *Hub) planDiff(ctx context.Context, robot string, fast bool) (*DiffResult, error) {
	link := h.Link(robot)
	if link == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoLink, robot)
	}
	peer, ok := h.peer(robot)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNoPeer, robot)
	}
	inv, _, _, _, err := h.fetchInventory(ctx, robot, link, peer)
	if err != nil {
		return nil, err
	}
	h.SetClientInventory(robot, inv)
	invByPath := map[string]*FileIndex{}
	for i := range inv.Files {
		invByPath[inv.Files[i].Path] = &inv.Files[i]
	}
	files, err := h.Scan()
	if err != nil {
		return nil, err
	}
	srcs := make([]sourceEntry, 0, len(files))
	for _, f := range files {
		sum, n, herr := h.hashSource(f.Path)
		if herr != nil {
			continue
		}
		srcs = append(srcs, sourceEntry{rel: f.Path, size: n, sum: sum})
	}
	sort.Slice(srcs, func(i, j int) bool { return srcs[i].rel < srcs[j].rel })
	snap := h.candidateSnapshot(srcs, inv)

	res := &DiffResult{Robot: robot}
	keep := map[string]bool{}
	for _, src := range srcs {
		keep[src.rel] = true
		dr := DiffReport{Path: src.rel, Exists: invByPath[src.rel] != nil, TotalSize: src.size, SumHex: src.sumHex()}
		res.Totals.TotalSize += src.size
		if fi := invByPath[src.rel]; fi != nil {
			dr.BeforeSize = fi.Size
			if fi.Size == src.size && fi.Sum == src.sum {
				dr.Same = true
				dr.ReusedBytes = src.size
				res.Totals.Same++
				res.Files = append(res.Files, dr)
				continue
			}
		}
		if fast {
			dr.NewBytes = src.size
			dr.DiffBytes = src.size
		} else {
			fp := h.planFile(ctx, robot, link, peer, src, invByPath, snap)
			if fp.err != "" {
				dr.Err = fp.err
				res.Errors = append(res.Errors, src.rel+": "+fp.err)
				dr.NewBytes = src.size
				dr.DiffBytes = src.size
			} else {
				dr.ReusedBytes = fp.plan.Stats.ReusedBytes
				dr.NewBytes = fp.plan.Stats.NewBytes
				dr.DiffBytes = fp.plan.Stats.NewBytes
			}
		}
		res.Totals.Changed++
		res.Totals.DiffBytes += dr.DiffBytes
		res.Totals.Reused += dr.ReusedBytes
		res.Totals.NewBytes += dr.NewBytes
		res.Files = append(res.Files, dr)
	}
	res.Totals.Files = len(res.Files)
	for _, fi := range inv.Files {
		if !keep[fi.Path] {
			res.Extras = append(res.Extras, fi.Path)
		}
	}
	sort.Strings(res.Extras)
	return res, nil
}

// normalizeSpans sorts and merges overlapping ranges.
func normalizeSpans(in []plan.Span) []plan.Span {
	merged := mergeSpans(toSpanPairs(in))
	out := make([]plan.Span, len(merged))
	for i, s := range merged {
		out[i] = plan.Span{Start: s.start, Len: s.length}
	}
	return out
}

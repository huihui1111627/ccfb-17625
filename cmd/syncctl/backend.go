// backend.go wires the sync engine to the dashboard and the CLI.
//
// The hub and every robot live in this one process: each robot has an
// engine.Client over its directory and a sample rate-limited simnet link. The
// backend owns the run lifecycle (start, pause, resume, fault injection), the
// comparison-only query, the chunk-size sweep and the demo corpus edits.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"tunnel-sync/internal/bench"
	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/config"
	"tunnel-sync/internal/demo"
	"tunnel-sync/internal/engine"
	"tunnel-sync/internal/plan"
	"tunnel-sync/internal/report"
	"tunnel-sync/internal/selftest"
	"tunnel-sync/internal/simnet"
	"tunnel-sync/internal/web"
	"tunnel-sync/internal/wildmatch"
)

// backend is the web.Backend implementation over a live engine.
type backend struct {
	mu     sync.Mutex
	cfg    *config.Store
	cfgRaw config.Config

	hub     *engine.Hub
	clients map[string]*engine.Client
	links   map[string]*simnet.Link

	runCtx     context.Context
	runCancel  context.CancelFunc
	running    bool
	paused     bool
	startedAt  time.Time
	finishedAt time.Time
	lastErr    string

	faults   config.Faults
	faultMu  sync.Mutex
	faultWG  sync.WaitGroup
	faultCtx context.CancelFunc

	// runReports holds the last completed run's per-robot reports so the
	// report tab and CSV export describe the run that just ended, not the
	// live files of a later in-flight run.
	runReports map[string]*engine.RobotReport
	runRound   string

	stopPump chan struct{}
}

func newBackend(cfgPath string, cfg config.Config, links map[string]*simnet.Link) (*backend, error) {
	store := config.NewStore(cfgPath, &cfg)
	b := &backend{
		cfg:      store,
		cfgRaw:   cfg,
		links:    links,
		clients:  map[string]*engine.Client{},
		stopPump: make(chan struct{}),
	}
	if err := b.build(); err != nil {
		return nil, err
	}
	return b, nil
}

// build constructs the hub and one client per robot. It is also called after
// a config change that affects chunking or exclusions.
func (b *backend) build() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buildLocked()
}

func (b *backend) buildLocked() error {
	cfg := b.cfgRaw
	root := cfg.HubRoot
	if root == "" {
		return errors.New("hub root is not configured")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	robotsRoot := cfg.RobotsRoot
	if err := os.MkdirAll(robotsRoot, 0o755); err != nil {
		return err
	}
	work := cfg.WorkDir
	if work == "" {
		work = filepath.Join(filepath.Dir(root), "work")
	}
	if err := os.MkdirAll(work, 0o755); err != nil {
		return err
	}

	ecfg := engine.Config{
		Root:           root,
		WorkDir:        filepath.Join(work, "hub"),
		UseAuto:        cfg.Chunk.Auto,
		Excludes:       append(append([]string{}, cfg.Excludes...), ".syncwork", "*.synctmp"),
		DeleteExtras:   cfg.DeletePolicy != config.KeepAll,
		DeletableGlobs: deletableGlobs(cfg),
		ExtraTryGlob:   cfg.ReuseGlobs,
		Batch:          cfg.RequestBatch,
	}
	if !cfg.Chunk.Auto {
		sp, err := chunker.Parse(cfg.Chunk.Spec)
		if err != nil {
			return err
		}
		ecfg.Spec = sp
	}
	hub, err := engine.NewHub(ecfg, b.links)
	if err != nil {
		return err
	}
	if b.hub != nil {
		b.hub.Close()
	}
	b.hub = hub

	// Build a client for every robot that does not yet have one, and re-point
	// existing clients' peer at the new hub.
	for _, name := range cfg.Robots {
		robotRoot := filepath.Join(robotsRoot, name)
		if err := os.MkdirAll(robotRoot, 0o755); err != nil {
			return err
		}
		excl := append(append([]string{}, cfg.Excludes...), ".syncwork", "*.synctmp")
		c, err := engine.NewClient(engine.ClientConfig{
			Root:           robotRoot,
			WorkDir:        filepath.Join(work, "clients", name),
			UseAuto:        cfg.Chunk.Auto,
			Spec:           ecfg.Spec,
			DeleteExtras:   cfg.DeletePolicy != config.KeepAll,
			DeletableGlobs: deletableGlobs(cfg),
			Excludes:       excl,
		})
		if err != nil {
			return err
		}
		b.clients[name] = c
		link := b.links[name]
		if link == nil {
			bw := simnet.Budget{
				UpBps: cfg.Bandwidth.UpBps, DownBps: cfg.Bandwidth.DownBps,
				RTT:   time.Duration(cfg.Bandwidth.RTTms) * time.Millisecond,
				Chunk: cfg.Bandwidth.Chunk,
			}
			link = simnet.NewLink(name, bw, uint64(len(name))*7919)
			b.links[name] = link
		}
		hub.SetLink(name, link)
		hub.RegisterPeer(name, c.Peer())
	}
	b.cfgRaw = cfg
	return nil
}

// deletableGlobs is the deletion filter sent to the robots: with "all" it is
// empty (everything extra goes), with "safe" it is the operator's list.
func deletableGlobs(cfg config.Config) []string {
	if cfg.DeletePolicy == config.DeleteSafe {
		return cfg.DeletableGlobs
	}
	return nil
}

func (b *backend) Close() {
	b.mu.Lock()
	cancel := b.runCancel
	b.runCancel = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	b.faultMu.Lock()
	if b.faultCtx != nil {
		b.faultCtx()
		b.faultCtx = nil
	}
	b.faultMu.Unlock()
	b.faultWG.Wait()
	close(b.stopPump)
	b.mu.Lock()
	if b.hub != nil {
		b.hub.Close()
	}
	b.mu.Unlock()
}

// Snapshot implements web.Backend.
func (b *backend) Snapshot() web.Snapshot {
	b.mu.Lock()
	running, paused, started, finished, lastErr := b.running, b.paused, b.startedAt, b.finishedAt, b.lastErr
	b.mu.Unlock()

	var (
		robots []web.RobotView
		totals web.TotalsView
	)
	if b.hub != nil {
		live := b.hub.RobotStatus()
		for _, name := range b.robotNames() {
			lv, ok := live[name]
			if !ok {
				rf := b.links[name]
				st := rf.Stats()
				lv = engine.RobotLive{Robot: name, Online: !st.Due, DownBps: st.DownBps, UpBps: st.UpBps, BytesSent: st.Down}
			}
			rv := web.RobotView{
				Robot:     name,
				Online:    lv.Online,
				DownBps:   lv.DownBps,
				UpBps:     lv.UpBps,
				BytesSent: lv.BytesSent,
				Current:   lv.Current,
				Files:     []web.FileView{},
			}
			paths := make([]string, 0, len(lv.Files))
			for p := range lv.Files {
				paths = append(paths, p)
			}
			sort.Strings(paths)
			var reused, total int64
			for _, p := range paths {
				fr := lv.Files[p]
				fv := toFileView(fr)
				if fr.Status == "ok" && fr.Action != "" {
					rv.WalkDone++
				}
				rv.WalkTotal++
				reused += fr.ReusedBytes
				total += fr.AfterSize
				if fr.NewBytes > 0 && fr.Status == "ok" {
					rv.Current = p
				}
				rv.Files = append(rv.Files, fv)
			}
			if total > 0 {
				rv.ReusedRatio = float64(reused) / float64(total)
			}
			robots = append(robots, rv)
		}
	}
	for _, r := range robots {
		for _, f := range r.Files {
			totals.TransferBytes += f.BytesSent
			totals.ReusedBytes += f.ReusedBytes
			totals.Files++
			if f.Action != "up-to-date" {
				totals.FullBytes += f.AfterSize
				totals.Changed++
			}
		}
	}
	return web.Snapshot{
		Running: running, Paused: paused, StartedAt: started, FinishedAt: finished,
		Totals: totals, Robots: robots, LastError: lastErr,
	}
}

func toFileView(fr engine.FileReport) web.FileView {
	status := fr.Status
	if fr.Action == engine.ActionUpToDate {
		status = "up-to-date"
	} else if fr.Action == engine.ActionSkipped {
		status = "pending"
	}
	segs := make([]web.SegmentView, 0, len(fr.Segments))
	for _, s := range fr.Segments {
		kind := "reuse"
		switch s.Kind {
		case engine.SegNew:
			kind = "new"
		case engine.SegSkip:
			kind = "skip"
		case engine.SegMatch:
			kind = "reuse"
		case engine.SegExec:
			kind = "reuse"
		}
		segs = append(segs, web.SegmentView{
			Kind: kind, Start: s.Start, Len: s.End - s.Start,
			SrcPath: s.SourceFile, SrcOff: s.SourceOff, Level: s.Level,
		})
	}
	label := fr.Action
	switch fr.Action {
	case engine.ActionUpToDate:
		label = "已一致"
	case engine.ActionUpdated:
		label = "已更新"
	case engine.ActionRestored:
		label = "已补齐"
	case engine.ActionRemoved:
		label = "已删除"
	case engine.ActionFailed:
		label = "失败"
	case engine.ActionSkipped:
		label = "待传"
	}
	if fr.Status == "ok" && fr.Action == "" {
		label = "进行中"
	}
	return web.FileView{
		Path: fr.Path, Status: status, StatusLabel: label,
		Action: fr.Action, ActionLabel: label,
		BeforeSize: fr.BeforeSize, AfterSize: fr.AfterSize, Size: fr.AfterSize,
		BytesSent: fr.BytesSent, MetaBytes: fr.MetaBytes, DataBytes: fr.DataBytes,
		NewBytes: fr.NewBytes, ReusedBytes: fr.ReusedBytes,
		BeforeHash: fr.BeforeHash, AfterHash: fr.AfterHash,
		Segments: segs,
		Timing: web.TimingView{
			PlanMs: fr.Timing.PlanMs, TransferMs: fr.Timing.TransferMs,
			VerifyMs: fr.Timing.VerifyMs,
			TotalMs:  fr.Timing.PlanMs + fr.Timing.ManifestMs + fr.Timing.TransferMs + fr.Timing.VerifyMs,
		},
		Finished: fr.Status == "ok" && fr.Action != "" && fr.Action != engine.ActionSkipped,
		Verified: fr.Status == "ok", Error: fr.Err, Retries: fr.Retries,
	}
}

func (b *backend) robotNames() []string { return b.cfgRaw.Robots }

func (b *backend) Start() error {
	b.mu.Lock()
	if b.running {
		b.mu.Unlock()
		return errors.New("a sync run is already in progress")
	}
	b.running = true
	b.paused = false
	b.startedAt = time.Now()
	b.finishedAt = time.Time{}
	b.lastErr = ""
	ctx, cancel := context.WithCancel(context.Background())
	b.runCtx, b.runCancel = ctx, cancel
	b.mu.Unlock()

	go b.run(ctx)
	return nil
}

func (b *backend) run(ctx context.Context) {
	defer func() {
		b.mu.Lock()
		b.running = false
		b.paused = false
		b.finishedAt = time.Now()
		b.persistFaultsLocked()
		b.mu.Unlock()
	}()
	if b.faults.Enabled {
		b.startFaults(ctx)
	}
	reps := b.hub.RunAllConverged(ctx, b.robotNames(), 3)
	for name, rep := range reps {
		if len(rep.Errors) > 0 && ctx.Err() == nil {
			b.mu.Lock()
			b.lastErr = name + ": " + rep.Errors[0]
			b.mu.Unlock()
		}
	}
	b.mu.Lock()
	b.runReports = reps
	b.runRound = fmt.Sprintf("%s-r%d", b.startedAt.Format("20060102-150405"), passCount(reps))
	b.mu.Unlock()
	b.faultWG.Wait()
	b.mu.Lock()
	if ctx.Err() == nil {
		b.persistFaultsLocked()
	}
	b.mu.Unlock()
}

func (b *backend) Pause() {
	b.mu.Lock()
	b.paused = true
	b.mu.Unlock()
	if b.hub != nil {
		b.hub.Pause()
	}
}

func (b *backend) Resume() {
	b.mu.Lock()
	b.paused = false
	b.mu.Unlock()
	if b.hub != nil {
		b.hub.Resume()
	}
}

func (b *backend) Diff(ctx context.Context) (*web.DiffView, error) {
	t0 := time.Now()
	var all []web.DiffRow
	for _, name := range b.robotNames() {
		res, err := b.hub.PlanDiff(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		for _, d := range res.Files {
			all = append(all, web.DiffRow{
				Robot: name, Path: d.Path, Exists: d.Exists, Same: d.Same,
				TotalSize: d.TotalSize, NewBytes: d.NewBytes, ReusedBytes: d.ReusedBytes,
				BeforeHash: "", AfterHash: d.SumHex,
			})
		}
	}
	return &web.DiffView{Rows: all, ElapsedMs: float64(time.Since(t0)) / float64(time.Millisecond)}, nil
}

func (b *backend) RunBench(ctx context.Context) (*bench.Result, error) {
	hubRoot := b.cfgRaw.HubRoot
	if hubRoot == "" {
		return nil, errors.New("hub root is not configured")
	}
	tmp, err := os.MkdirTemp("", "tunnel-bench-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	// Build an "old" tree: for every robot, its current copy. The first
	// robot's tree is the fairest baseline (it is the one most recently synced
	// if a run completed).
	// Every robot has its own tree; the benchmark pairs hub files with the
	// same-named file from the first robot that has one.
	oldDir := filepath.Join(tmp, "old")
	if err := os.MkdirAll(oldDir, 0o755); err != nil {
		return nil, err
	}
	dirs := b.robotNames()
	if len(dirs) == 0 {
		entries, _ := os.ReadDir(b.cfgRaw.RobotsRoot)
		for _, e := range entries {
			if e.IsDir() {
				dirs = append(dirs, e.Name())
			}
		}
	}
	for _, name := range dirs {
		src := filepath.Join(b.cfgRaw.RobotsRoot, name)
		if st, err := os.Stat(src); err != nil || !st.IsDir() {
			continue
		}
		if err := walkCopyMissing(src, oldDir); err != nil {
			return nil, err
		}
	}
	cases := bench.DefaultCases()
	return bench.Run(ctx, hubRoot, oldDir, cases, 1<<30, 4)
}

func copyTree(robots []string, robotsRoot, dst string) error {
	if len(robots) == 0 {
		return os.MkdirAll(dst, 0o755)
	}
	src := filepath.Join(robotsRoot, robots[0])
	if _, err := os.Stat(src); err != nil {
		return err
	}
	return walkCopy(src, dst)
}

// walkCopyMissing copies files not yet present in dst, so a later robot only
// fills the gaps the first robot did not have.
func walkCopyMissing(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if base := filepath.Base(path); base == ".syncwork" {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if _, err := os.Stat(target); err == nil {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return copyFile(path, target)
	})
}

func walkCopy(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if base := filepath.Base(path); base == ".syncwork" {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return copyFile(path, target)
	})
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	buf := make([]byte, 1<<20)
	for {
		n, err := in.Read(buf)
		if n > 0 {
			if _, werr := out.Write(buf[:n]); werr != nil {
				out.Close()
				return werr
			}
		}
		if err != nil {
			break
		}
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func (b *backend) Mutate(ctx context.Context, round int) ([]string, error) {
	hubRoot := b.cfgRaw.HubRoot
	if hubRoot == "" {
		return nil, errors.New("hub root is not configured")
	}
	if b.running {
		return nil, errors.New("cannot edit the hub while a sync is running")
	}
	c := &demo.Corpus{HubRoot: hubRoot, Root: filepath.Dir(hubRoot)}
	lay := demo.LayoutFromDir(hubRoot)
	if err := demo.RefreshRows(c); err != nil {
		return nil, err
	}
	if round <= 0 {
		round = len(c.Rows) + 1
	}
	r, err := demo.Mutate(c, round, b.cfgRaw.Faults.Seed, lay)
	if err != nil {
		return nil, err
	}
	return r.Ops, nil
}

func (b *backend) Rounds() ([]web.RoundInfo, web.CorpusInfo) {
	var rounds []web.RoundInfo
	var info web.CorpusInfo
	hubRoot := b.cfgRaw.HubRoot
	if hubRoot == "" {
		return rounds, info
	}
	c := &demo.Corpus{HubRoot: hubRoot, Root: filepath.Dir(hubRoot)}
	_ = demo.RefreshRows(c)
	info.Seed = b.cfgRaw.Faults.Seed
	for _, r := range c.Rows {
		info.TotalBytes += r.Size
		info.Files++
	}
	for i := 0; i <= 12; i++ {
		rounds = append(rounds, web.RoundInfo{Index: i, Summary: roundSummary(i)})
	}
	return rounds, info
}

func roundSummary(i int) string {
	switch i {
	case 0:
		return "初始部署"
	case 1:
		return "插入/删除/改写/追加/改名/小文件/新模型"
	default:
		return "同上变化序列"
	}
}

func (b *backend) Config() config.Config {
	return b.cfg.Snapshot()
}

func (b *backend) UpdateConfig(fn func(*config.Config) error) error {
	if err := b.cfg.Update(fn); err != nil {
		return err
	}
	snap := b.cfg.Snapshot()
	// Validate the new rules before they touch a run.
	if _, err := wildmatch.SetFrom(snap.Excludes); err != nil {
		return err
	}
	if _, err := wildmatch.SetFrom(snap.DeletableGlobs); err != nil {
		return err
	}
	if !snap.Chunk.Auto {
		if _, err := chunker.Parse(snap.Chunk.Spec); err != nil {
			return err
		}
	}

	b.mu.Lock()
	b.cfgRaw = snap
	switch snap.DeletePolicy {
	case config.DeleteSafe:
		if _, err := wildmatch.SetFrom(snap.DeletableGlobs); err != nil {
			return err
		}
	}
	// Bandwidth and faults apply live.
	for _, l := range b.links {
		l.SetBudget(simnet.Budget{
			UpBps: snap.Bandwidth.UpBps, DownBps: snap.Bandwidth.DownBps,
			RTT: time.Duration(snap.Bandwidth.RTTms) * time.Millisecond, Chunk: snap.Bandwidth.Chunk,
		})
		if snap.Faults.PacketLossEvery > 0 {
			l.LostAfter(snap.Faults.PacketLossEvery)
		} else {
			l.LostAfter(0)
		}
	}
	hc := b.hub.Config()
	rebuild := b.hub == nil ||
		snap.Chunk.Auto != hc.UseAuto ||
		(!snap.Chunk.Auto && snap.Chunk.Spec != hc.Spec.String()) ||
		!equalStrings(snap.Excludes, hc.Excludes) ||
		(snap.DeletePolicy != config.KeepAll) != hc.DeleteExtras ||
		!equalStrings(deletableGlobs(snap), hc.DeletableGlobs)
	running := b.running
	b.mu.Unlock()
	if rebuild && !running {
		if err := b.build(); err != nil {
			return err
		}
	}
	return nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (b *backend) Outage(seconds int) {
	for _, l := range b.links {
		l.Outage(time.Duration(seconds) * time.Second)
	}
}

// ExportReport builds the report from the last completed run, or from live
// state if a run is still going.
func (b *backend) ExportReport() (*report.Report, error) {
	b.mu.Lock()
	reps := b.runReports
	runID := b.runRound
	b.mu.Unlock()
	if len(reps) == 0 {
		// A run is still going: export what has finished so far.
		if b.IsRunning() {
			rows := b.liveRows()
			if len(rows) == 0 {
				return nil, errors.New("no completed files to report yet")
			}
			rep := &report.Report{GeneratedAt: time.Now(), RunID: runID + "-partial", Rows: rows}
			report.Summarize(rep)
			return rep, nil
		}
		return nil, errors.New("no sync run has completed yet")
	}
	rep := &report.Report{GeneratedAt: time.Now(), RunID: runID, Rows: rowsFromReports(reps)}
	report.Summarize(rep)
	return rep, nil
}

func passCount(reps map[string]*engine.RobotReport) int {
	max := 1
	for _, r := range reps {
		if r.Passes > max {
			max = r.Passes
		}
	}
	return max
}

// rowsFromReports turns finished robot reports into export rows.
func rowsFromReports(reps map[string]*engine.RobotReport) []report.FileRow {
	names := make([]string, 0, len(reps))
	for n := range reps {
		names = append(names, n)
	}
	sort.Strings(names)
	var rows []report.FileRow
	for _, name := range names {
		rep := reps[name]
		files := append([]engine.FileReport(nil), rep.Files...)
		sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
		for _, fr := range files {
			row := report.FileRow{
				Robot: name, Path: fr.Path, Action: fr.Action,
				BeforeSize: fr.BeforeSize, AfterSize: fr.AfterSize,
				BeforeHash: fr.BeforeHash, AfterHash: fr.AfterHash,
				BytesSent: fr.BytesSent, ReusedBytes: fr.ReusedBytes, NewBytes: fr.NewBytes,
				ElapsedMs: fr.Timing.PlanMs + fr.Timing.ManifestMs + fr.Timing.TransferMs + fr.Timing.VerifyMs,
				Status:    fr.Status, Error: fr.Err,
				Verified: fr.Status == engine.StatusOK && fr.Action != engine.ActionFailed,
			}
			if fr.Action != engine.ActionUpToDate {
				row.FullBytes = fr.AfterSize
			}
			rows = append(rows, row)
		}
	}
	return rows
}

func (b *backend) IsRunning() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.running
}

func (b *backend) runID() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.startedAt.IsZero() {
		return "adhoc"
	}
	return b.startedAt.Format("20060102-150405")
}

func (b *backend) liveRows() []report.FileRow {
	live := b.hub.RobotStatus()
	var rows []report.FileRow
	names := make([]string, 0, len(live))
	for n := range live {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		lv := live[name]
		paths := make([]string, 0, len(lv.Files))
		for p := range lv.Files {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		for _, p := range paths {
			fr := lv.Files[p]
			if fr.Action == "" || fr.Status == "" {
				continue
			}
			row := report.FileRow{
				Robot: name, Path: p, Action: fr.Action,
				BeforeSize: fr.BeforeSize, AfterSize: fr.AfterSize,
				BeforeHash: fr.BeforeHash, AfterHash: fr.AfterHash,
				BytesSent: fr.BytesSent, ReusedBytes: fr.ReusedBytes, NewBytes: fr.NewBytes,
				ElapsedMs: fr.Timing.PlanMs + fr.Timing.ManifestMs + fr.Timing.TransferMs + fr.Timing.VerifyMs,
				Status:    fr.Status, Error: fr.Err, Verified: fr.Status == "ok" && fr.Action != engine.ActionFailed,
			}
			if fr.Action != engine.ActionUpToDate {
				row.FullBytes = fr.AfterSize
			}
			rows = append(rows, row)
		}
	}
	return rows
}

// startFaults runs the disturbance script for one sync: random outages, packet
// loss and hub-source edits, all deterministic from the configured seed.
func (b *backend) startFaults(ctx context.Context) {
	f := b.faults
	if f.OutageEverySec <= 0 && f.PacketLossEvery <= 0 && f.SourceEditEvery <= 0 {
		return
	}
	fctx, cancel := context.WithCancel(ctx)
	b.faultMu.Lock()
	b.faultCtx = cancel
	b.faultMu.Unlock()
	r := newFaultRand(uint64(f.Seed))
	b.faultWG.Add(1)
	go func() {
		defer b.faultWG.Done()
		defer cancel()
		if f.PacketLossEvery > 0 {
			for _, l := range b.links {
				l.LostAfter(f.PacketLossEvery)
			}
		}
		nextOutage := time.Now()
		nextEdit := time.Now()
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-fctx.Done():
				return
			case now := <-tick.C:
				if f.OutageEverySec > 0 && !now.Before(nextOutage) {
					min := time.Duration(f.OutageMinMs) * time.Millisecond
					max := time.Duration(f.OutageMaxMs) * time.Millisecond
					d := min
					if max > min {
						d = min + time.Duration(r.Int63n(int64(max-min)))
					}
					for _, l := range b.links {
						l.Outage(d)
					}
					nextOutage = now.Add(time.Duration(f.OutageEverySec) * time.Second)
				}
				if f.SourceEditEvery > 0 && !now.Before(nextEdit) {
					b.editOneSource(r)
					nextEdit = now.Add(time.Duration(f.SourceEditEvery) * time.Second)
				}
			}
		}
	}()
}

func (b *backend) persistFaultsLocked() {
	// Nothing to persist; faults are configured by the UI and stored in the
	// config file already.
}

// editOneSource rewrites one hub file the way a daytime correction would: an
// in-place range rewrite while a sync is running.
func (b *backend) editOneSource(r *faultRand) {
	editHubOnce(b.cfgRaw.HubRoot, r)
}

func editHubOnce(root string, r *faultRand) {
	var files []string
	filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		base := filepath.Base(path)
		if strings.HasPrefix(base, ".") || strings.HasSuffix(base, ".synctmp") {
			return nil
		}
		files = append(files, path)
		return nil
	})
	if len(files) == 0 {
		return
	}
	p := files[r.Intn(len(files))]
	st, err := os.Stat(p)
	if err != nil || st.Size() < 8192 {
		return
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	off := r.Int63n(st.Size() - 4096)
	buf := make([]byte, 2048)
	r.fill(buf)
	f.WriteAt(buf, off)
}

// ---------- small deterministic PRNG for fault injection ----------

type faultRand struct{ s [4]uint64 }

func newFaultRand(seed uint64) *faultRand {
	r := &faultRand{}
	x := seed
	for i := range r.s {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		r.s[i] = z
	}
	if r.s[0] == 0 {
		r.s[0] = 1
	}
	return r
}

func (r *faultRand) next() uint64 {
	res := r.s[1]*5<<7 | r.s[1]*5>>57
	res *= 9
	t := r.s[1] << 17
	r.s[2] ^= r.s[0]
	r.s[3] ^= r.s[1]
	r.s[1] ^= r.s[2]
	r.s[0] ^= r.s[3]
	r.s[2] ^= t
	r.s[3] = r.s[3]<<45 | r.s[3]>>19
	return res
}

func (r *faultRand) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.next() % uint64(n))
}

func (r *faultRand) Int63n(n int64) int64 {
	if n <= 0 {
		return 0
	}
	return int64(r.next() % uint64(n))
}

func (r *faultRand) fill(p []byte) {
	for i := 0; i+8 <= len(p); i += 8 {
		v := r.next()
		for j := 0; j < 8; j++ {
			p[i+j] = byte(v >> (8 * uint(j)))
		}
	}
	for i := len(p) - len(p)%8; i < len(p); i++ {
		p[i] = byte(r.next())
	}
}

// ---------- engine adapter for the self-test ----------

// newEngine builds a selftest.Engine over the same hub/client wiring as the
// dashboard, so the acceptance test exercises the shipping code path.
func newEngine(cfg config.Config, robots []string, chunkPolicy config.ChunkPolicy) (selftest.Engine, error) {
	e := &selftestEngine{cfg: cfg, robots: robots}
	links := map[string]*simnet.Link{}
	for i, name := range robots {
		b := simnet.Budget{
			UpBps: cfg.Bandwidth.UpBps, DownBps: cfg.Bandwidth.DownBps,
			RTT: time.Duration(cfg.Bandwidth.RTTms) * time.Millisecond, Chunk: cfg.Bandwidth.Chunk,
		}
		links[name] = simnet.NewLink(name, b, uint64(i+1)*104729)
	}
	ecfg := engine.Config{
		Root:         cfg.HubRoot,
		WorkDir:      filepath.Join(cfg.WorkDir, "hub"),
		UseAuto:      cfg.Chunk.Auto,
		Excludes:     append(append([]string{}, cfg.Excludes...), ".syncwork", "*.synctmp"),
		DeleteExtras: false,
		ExtraTryGlob: cfg.ReuseGlobs,
		Batch:        cfg.RequestBatch,
		ChunkBatch:   64 << 10,
	}
	if !cfg.Chunk.Auto {
		sp, err := chunker.Parse(cfg.Chunk.Spec)
		if err != nil {
			return nil, err
		}
		ecfg.Spec = sp
	}
	hub, err := engine.NewHub(ecfg, links)
	if err != nil {
		return nil, err
	}
	e.hub = hub
	e.clients = map[string]*engine.Client{}
	e.links = links
	for _, name := range robots {
		robotRoot := filepath.Join(cfg.RobotsRoot, name)
		c, err := engine.NewClient(engine.ClientConfig{
			Root:     robotRoot,
			WorkDir:  filepath.Join(cfg.WorkDir, "clients", name),
			UseAuto:  cfg.Chunk.Auto,
			Spec:     ecfg.Spec,
			Excludes: ecfg.Excludes,
		})
		if err != nil {
			hub.Close()
			return nil, err
		}
		e.clients[name] = c
		hub.RegisterPeer(name, c.Peer())
	}
	e.hubRoot = cfg.HubRoot
	e.robotsRoot = cfg.RobotsRoot
	return e, nil
}

type selftestEngine struct {
	spec       config.Faults
	cfg        config.Config
	robots     []string
	hub        *engine.Hub
	clients    map[string]*engine.Client
	links      map[string]*simnet.Link
	hubRoot    string
	robotsRoot string
}

func (e *selftestEngine) RunOnce(ctx context.Context) (selftest.RunSummary, error) {
	s := e.spec
	// Install the round's fault schedule, then run every robot.
	e.hub.SetFaults(engine.FaultSpec{
		Enabled:         s.Enabled,
		OutageEvery:     time.Duration(s.OutageEverySec) * time.Second,
		OutageMin:       time.Duration(s.OutageMinMs) * time.Millisecond,
		OutageMax:       time.Duration(s.OutageMaxMs) * time.Millisecond,
		PacketLossEvery: s.PacketLossEvery,
		Seed:            uint64(s.Seed),
	})
	// Change the hub while the sync runs, the way a daytime correction lands
	// mid-transfer (only when a cadence is configured).
	stop := make(chan struct{})
	done := make(chan struct{})
	if s.Enabled && s.SourceEditEvery > 0 {
		go func() {
			defer close(done)
			r := newFaultRand(uint64(s.Seed) + 0x51ed)
			t := time.NewTicker(time.Duration(s.SourceEditEvery) * time.Second)
			defer t.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				case <-t.C:
					editHubOnce(e.hubRoot, r)
				}
			}
		}()
	} else {
		close(done)
	}
	if s.Enabled && s.OutageEverySec > 0 {
		// The hub's outage loop is driven by SetFaults; nothing else to arm.
	}
	t0 := time.Now()
	reps := e.hub.RunAll(ctx, e.robots)
	close(stop)
	<-done
	var sum selftest.RunSummary
	var firstErr error
	for _, rep := range reps {
		sum.TransferBytes += rep.Totals.TransferBytes
		sum.FullBytes += rep.Totals.FullBytes
		sum.ReusedBytes += rep.Totals.ReusedBytes
		sum.Files += len(rep.Files)
		sum.Changed += rep.Totals.FilesChanged
		sum.Failed += rep.Totals.FilesFailed
		if len(rep.Errors) > 0 && firstErr == nil {
			firstErr = errors.New(strings.Join(rep.Errors, "; "))
		}
	}
	sum.ElapsedMs = float64(time.Since(t0)) / float64(time.Millisecond)
	// Disarm faults between rounds.
	e.hub.SetFaults(engine.FaultSpec{})
	return sum, firstErr
}

func (e *selftestEngine) DiffAll(ctx context.Context) ([]selftest.DiffRow, error) {
	var out []selftest.DiffRow
	for _, name := range e.robots {
		res, err := e.hub.PlanDiff(ctx, name)
		if err != nil {
			return nil, err
		}
		for _, d := range res.Files {
			out = append(out, selftest.DiffRow{
				Robot: name, Path: d.Path, Exists: d.Exists, Same: d.Same,
				TotalSize: d.TotalSize, NewBytes: d.NewBytes, ReusedBytes: d.ReusedBytes,
				BeforeHash: "", AfterHash: d.SumHex,
			})
		}
	}
	return out, nil
}

func (e *selftestEngine) Faults(f config.Faults) {
	e.spec = f
}

func (e *selftestEngine) Close() error {
	if e.hub != nil {
		e.hub.SetFaults(engine.FaultSpec{})
		for _, l := range e.links {
			l.Heal()
			l.Resume()
		}
		return e.hub.Close()
	}
	return nil
}

var _ = plan.Plan{}
var _ = fmt.Sprintf
var _ = sort.Strings

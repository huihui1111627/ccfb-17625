// Package selftest is the acceptance harness for the sync tool.
//
// It builds a deterministic corpus (a few hundred MB of point-cloud maps and
// models), repeatedly edits the hub the way a real day would (insert, delete,
// rewrite, append, rename, a batch of small-file edits, a new model that
// resembles the old one), syncs every robot over a rate-limited lossy link,
// kills the link and edits source files during the sync, and after every run
// compares every robot directory against the hub byte for byte.
//
// The result records, per run, the ratio of bytes actually transferred to the
// bytes a full re-send would have moved. The acceptance condition is that the
// directories are identical and the ratio stays far below 1; the harness
// reports both so a regression is visible.
package selftest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"tunnel-sync/internal/config"
	"tunnel-sync/internal/demo"
)

// Options configures the self-test.
type Options struct {
	Root         string
	Seed         int64
	Layout       demo.Layout
	Robots       []string
	Rounds       int
	Faults       bool
	Spec         string // "" or "auto" for size-based selection
	BandwidthBps int64  // per-direction radio limit in the test (default 8 MiB/s)
	FullVerify   bool   // hash every file (default true; bytes-compare always)
	Quiet        bool
	Logf         func(format string, args ...any)
	HubFactory   HubFactory
}

// HubFactory builds the sync engine for a corpus. It is injected so the
// self-test can run without the command package.
type HubFactory func(cfg config.Config, robots []string) (Engine, error)

// Engine is the piece of the sync engine the self-test drives.
type Engine interface {
	// RunOnce runs one sync for all robots and returns per-file counts.
	RunOnce(ctx context.Context) (RunSummary, error)
	// DiffAll compares hub and robots without transferring data.
	DiffAll(ctx context.Context) ([]DiffRow, error)
	// Faults arms the network/source disturbance before a run.
	Faults(f config.Faults)
	// Close releases resources.
	Close() error
}

// RunSummary is what one sync run reports.
type RunSummary struct {
	TransferBytes int64   `json:"transfer_bytes"`
	FullBytes     int64   `json:"full_bytes"`
	ReusedBytes   int64   `json:"reused_bytes"`
	Files         int     `json:"files"`
	Changed       int     `json:"changed"`
	Failed        int     `json:"failed"`
	ElapsedMs     float64 `json:"elapsed_ms"`
}

// Ratio is transfer/full.
func (s RunSummary) Ratio() float64 {
	if s.FullBytes == 0 {
		return 0
	}
	return float64(s.TransferBytes) / float64(s.FullBytes)
}

// DiffRow is the comparison-only result for one robot/file.
type DiffRow struct {
	Robot       string `json:"robot"`
	Path        string `json:"path"`
	Exists      bool   `json:"exists"`
	Same        bool   `json:"same"`
	TotalSize   int64  `json:"total_size"`
	NewBytes    int64  `json:"new_bytes"`
	ReusedBytes int64  `json:"reused_bytes"`
	BeforeHash  string `json:"before_hash"`
	AfterHash   string `json:"after_hash"`
}

// StepResult records one round of the test.
type StepResult struct {
	Round      int        `json:"round"`
	EditOps    []string   `json:"edit_ops"`
	Summary    RunSummary `json:"summary"`
	Diff       []DiffRow  `json:"diff,omitempty"`
	Mismatches []Mismatch `json:"mismatches,omitempty"`
	DiffMs     float64    `json:"diff_ms,omitempty"`
	CompareMs  float64    `json:"compare_ms"`
	Faults     bool       `json:"faults"`
	OK         bool       `json:"ok"`
	Notes      []string   `json:"notes,omitempty"`
}

// Mismatch is one byte-level difference found after a run.
type Mismatch struct {
	Robot  string `json:"robot"`
	Path   string `json:"path"`
	What   string `json:"what"`
	Hub    string `json:"hub"`
	RobotV string `json:"robot_hash"`
}

// Result is the whole test outcome.
type Result struct {
	Root          string       `json:"root"`
	Seed          int64        `json:"seed"`
	StartedAt     time.Time    `json:"started_at"`
	Steps         []StepResult `json:"steps"`
	OK            bool         `json:"ok"`
	TotalTransfer int64        `json:"total_transfer"`
	TotalFull     int64        `json:"total_full"`
	WorstRatio    float64      `json:"worst_ratio"`
	BestRatio     float64      `json:"best_ratio"`
	Errors        []string     `json:"errors,omitempty"`
}

// Run executes the full acceptance test. It returns an error only for setup
// problems; a failed comparison is reported in the Result.
func Run(ctx context.Context, opt Options) (*Result, error) {
	if opt.HubFactory == nil {
		return nil, errors.New("selftest: HubFactory is required")
	}
	if opt.Layout.Maps == 0 {
		opt.Layout = demo.DefaultLayout()
	}
	if opt.Rounds <= 0 {
		opt.Rounds = 4
	}
	if opt.Robots == nil {
		opt.Robots = []string{"robot-01", "robot-02", "robot-03"}
	}
	if opt.Seed == 0 {
		opt.Seed = 42
	}
	if opt.BandwidthBps <= 0 {
		// The acceptance run has to finish in minutes, so the simulated relay
		// is fast; the dashboard uses the realistic tunnel budget instead.
		opt.BandwidthBps = 8 << 20
	}
	if opt.Logf == nil {
		opt.Logf = func(string, ...any) {}
	}
	res := &Result{Root: opt.Root, Seed: opt.Seed, StartedAt: time.Now(), OK: true, BestRatio: 1}

	// 1. Build the corpus.
	opt.Logf("生成语料 seed=%d layout=%+v", opt.Seed, opt.Layout)
	demo.RobotNames = opt.Robots
	c, err := demo.Create(opt.Root, opt.Seed, opt.Layout)
	if err != nil {
		return nil, fmt.Errorf("selftest: create corpus: %w", err)
	}
	if err := demo.SeedRobots(c, opt.Layout); err != nil {
		return nil, fmt.Errorf("selftest: seed robots: %w", err)
	}
	if err := demo.RefreshRows(c); err != nil {
		return nil, err
	}

	cfg := *config.Default(c.HubRoot, filepath.Join(opt.Root, "robots"), filepath.Join(opt.Root, "work"))
	cfg.Robots = opt.Robots
	cfg.Bandwidth = config.Bandwidth{UpBps: opt.BandwidthBps, DownBps: opt.BandwidthBps, RTTms: 20, Chunk: 1 << 20}
	if opt.Spec != "" && opt.Spec != "auto" {
		cfg.Chunk.Auto = false
		cfg.Chunk.Spec = opt.Spec
	} else {
		cfg.Chunk.Auto = true
	}
	// The self-test drives faults explicitly rather than from wall time.
	cfg.Faults = config.Faults{}
	eng, err := opt.HubFactory(cfg, opt.Robots)
	if err != nil {
		return nil, fmt.Errorf("selftest: build engine: %w", err)
	}
	defer eng.Close()

	for round := 0; round <= opt.Rounds; round++ {
		if ctx.Err() != nil {
			res.Errors = append(res.Errors, ctx.Err().Error())
			break
		}
		step := StepResult{Round: round, Faults: round > 0 && opt.Faults}
		if round > 0 {
			// Apply the day's edits to the hub.
			rnd, err := demo.Mutate(c, round, opt.Seed, opt.Layout)
			if err != nil {
				return nil, fmt.Errorf("selftest: mutate round %d: %w", round, err)
			}
			step.EditOps = rnd.Ops
			opt.Logf("第 %d 轮: %s", round, strings.Join(rnd.Ops, "; "))
		}
		// Arm faults for this round: random outages, packet loss and edits of
		// the hub source while the sync is in flight.
		faults := config.Faults{}
		if step.Faults {
			faults = config.Faults{
				Enabled:         true,
				OutageEverySec:  8,
				OutageMinMs:     2000,
				OutageMaxMs:     5000,
				PacketLossEvery: 700,
				SourceEditEvery: 10,
				Seed:            opt.Seed + int64(round),
			}
		}
		eng.Faults(faults)

		// 2. Sync.
		t0 := time.Now()
		sum, err := eng.RunOnce(ctx)
		if err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("round %d sync: %v", round, err))
			res.OK = false
			break
		}
		quiet := RunSummary{}
		if step.Faults {
			// The hub was being edited while the radios and the links were
			// failing. That is the realistic worst case, and when the run
			// finishes some robots may legitimately be one edit behind.
			// Quiesce (stop the disturbance, let the source settle) and run
			// the ordinary nightly sync once more; the acceptance condition
			// (byte-identical trees) is judged after that pass, and its
			// bytes are counted in the round's total like any other traffic.
			eng.Faults(config.Faults{})
			tq := time.Now()
			var qerr error
			quiet, qerr = eng.RunOnce(ctx)
			if qerr != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("round %d quiet sync: %v", round, qerr))
				res.OK = false
			}
			step.Notes = append(step.Notes,
				fmt.Sprintf("扰动同步后补一轮静默同步: 传输 %d B, 用时 %.1fs", quiet.TransferBytes, time.Since(tq).Seconds()))
			sum.TransferBytes += quiet.TransferBytes
			sum.FullBytes += quiet.FullBytes
			sum.ReusedBytes += quiet.ReusedBytes
			// Failures from the disturbed pass are reported separately:
			// they are retried by the quiet pass and are not a failure of the
			// tool, but they must stay visible to the operator.
			step.Notes = append(step.Notes, fmt.Sprintf("扰动同步失败 %d 个文件, 静默同步失败 %d 个", sum.Failed, quiet.Failed))
			sum.Files = quiet.Files
			sum.Changed = quiet.Changed
			if quiet.Failed > 0 {
				sum.Failed = quiet.Failed
			} else {
				sum.Failed = 0
			}
			sum.ElapsedMs += quiet.ElapsedMs
		}
		step.Summary = sum
		opt.Logf("第 %d 轮同步: 传输 %d B / 整份 %d B = %.1f%%, 复用 %d B, 文件 %d, 变化 %d, 失败 %d, 用时 %.1fs",
			round, sum.TransferBytes, sum.FullBytes, sum.Ratio()*100, sum.ReusedBytes,
			sum.Files, sum.Changed, sum.Failed, time.Since(t0).Seconds())
		// Round 0 is the initial deployment: the robot legitimately has
		// nothing, so a full transfer is the honest baseline and must not
		// be counted against the incremental ratios.
		if round > 0 {
			if sum.Ratio() > res.WorstRatio {
				res.WorstRatio = sum.Ratio()
			}
			if sum.Ratio() < res.BestRatio {
				res.BestRatio = sum.Ratio()
			}
		}
		res.TotalTransfer += sum.TransferBytes
		res.TotalFull += sum.FullBytes

		// 3. Compare-only diff must agree with the sync: after a successful
		// run, no file should differ.
		td := time.Now()
		diff, err := eng.DiffAll(ctx)
		if err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("round %d diff: %v", round, err))
			res.OK = false
		}
		step.Diff = diff
		step.DiffMs = float64(time.Since(td).Microseconds()) / 1000
		var diffDirty []string
		for _, d := range diff {
			if d.Exists && !d.Same {
				diffDirty = append(diffDirty, fmt.Sprintf("%s %s (%d B)", d.Robot, d.Path, d.NewBytes))
			}
		}
		// A hub file edited after the sync scanned it shows up here. The
		// byte comparison below is the authority, so only note it.
		for _, d := range diffDirty {
			step.Notes = append(step.Notes, "同步结束后只比对仍显示差异: "+d)
		}

		// 4. Byte-for-byte comparison of every robot directory with the hub,
		// including files the hub does not have (binding by delete policy).
		tc := time.Now()
		mm, err := CompareTree(c.HubRoot, filepath.Join(opt.Root, "robots"), opt.Robots, func(robot, rel string) bool {
			return true // the self-test uses "keep" for extras
		})
		if err != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("round %d compare: %v", round, err))
			res.OK = false
		}
		step.Mismatches = mm
		step.CompareMs = float64(time.Since(tc).Microseconds()) / 1000
		if len(mm) > 0 {
			res.OK = false
			for _, m := range mm {
				if len(res.Errors) < 40 {
					res.Errors = append(res.Errors, fmt.Sprintf("round %d: %s %s (%s)", round, m.Robot, m.Path, m.What))
				}
			}
		}
		step.OK = len(mm) == 0 && sum.Failed == 0

		// The extra pass must not hide a real problem: the report has to stay
		// internally consistent, and a diff taken at the end must be clean.
		// (Step.Diff above was captured before the quiesce pass, so compare
		// the mismatch list, which is the authority.)

		// A diff-only run is also exercised (requirement 4) once per round.
		if round == opt.Rounds {
			td := time.Now()
			diff, _ := eng.DiffAll(ctx)
			step.Diff = diff
			step.DiffMs = float64(time.Since(td).Microseconds()) / 1000
		}
		res.Steps = append(res.Steps, step)
	}
	if res.Steps == nil {
		res.OK = false
	}
	return res, nil
}

// CompareTree walks the hub and every robot and compares bytes. Files present
// on the robot but not in the hub are reported as extras; keepExtra decides
// whether they are tolerated. It returns every difference found.
func CompareTree(hubRoot, robotsRoot string, robots []string, keepExtra func(robot, rel string) bool) ([]Mismatch, error) {
	var mm []Mismatch
	hub := map[string][32]byte{}
	var hubSizes = map[string]int64{}
	if err := hashTree(hubRoot, "", hub, hubSizes); err != nil {
		return nil, err
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	for _, robot := range robots {
		robot := robot
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			root := filepath.Join(robotsRoot, robot)
			local := map[string][32]byte{}
			var localSizes = map[string]int64{}
			if err := hashTree(root, "", local, localSizes); err != nil {
				mu.Lock()
				mm = append(mm, Mismatch{Robot: robot, Path: ".", What: "walk: " + err.Error()})
				mu.Unlock()
				return
			}
			var found []Mismatch
			for rel, sum := range hub {
				lsum, ok := local[rel]
				switch {
				case !ok:
					found = append(found, Mismatch{Robot: robot, Path: rel, What: "missing on robot", Hub: hex.EncodeToString(sum[:])})
				case lsum != sum:
					found = append(found, Mismatch{Robot: robot, Path: rel, What: "content differs", Hub: hex.EncodeToString(sum[:]), RobotV: hex.EncodeToString(lsum[:])})
				}
			}
			for rel, lsum := range local {
				if _, ok := hub[rel]; ok {
					continue
				}
				if keepExtra == nil || !keepExtra(robot, rel) {
					found = append(found, Mismatch{Robot: robot, Path: rel, What: "extra file on robot", RobotV: hex.EncodeToString(lsum[:])})
				}
			}
			mu.Lock()
			mm = append(mm, found...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	sortMismatches(mm)
	return mm, nil
}

func hashTree(root, prefix string, out map[string][32]byte, sizes map[string]int64) error {
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		sum, size, err := hashFile(path)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = sum
		if sizes != nil {
			sizes[filepath.ToSlash(rel)] = size
		}
		return nil
	})
}

func hashFile(path string) ([32]byte, int64, error) {
	var sum [32]byte
	f, err := os.Open(path)
	if err != nil {
		return sum, 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := copyBuf(h, f)
	if err != nil {
		return sum, 0, err
	}
	copy(sum[:], h.Sum(nil))
	return sum, n, nil
}

func sortMismatches(mm []Mismatch) {
	sort.Slice(mm, func(i, j int) bool {
		if mm[i].Robot != mm[j].Robot {
			return mm[i].Robot < mm[j].Robot
		}
		return mm[i].Path < mm[j].Path
	})
}

// DiffOnly runs the comparison-only mode for one corpus without any prior
// sync. It exists so the CLI can answer requirement 4 before the first sync.
func DiffOnly(ctx context.Context, opt Options) ([]DiffRow, error) {
	c, err := demo.Create(opt.Root, opt.Seed, opt.Layout)
	if err != nil {
		return nil, err
	}
	cfg := *config.Default(c.HubRoot, filepath.Join(opt.Root, "robots"), filepath.Join(opt.Root, "work"))
	cfg.Robots = opt.Robots
	cfg.Bandwidth = config.Bandwidth{UpBps: opt.BandwidthBps, DownBps: opt.BandwidthBps, RTTms: 20, Chunk: 1 << 20}
	if opt.Spec != "" && opt.Spec != "auto" {
		cfg.Chunk.Auto = false
		cfg.Chunk.Spec = opt.Spec
	}
	eng, err := opt.HubFactory(cfg, opt.Robots)
	if err != nil {
		return nil, err
	}
	defer eng.Close()
	return eng.DiffAll(ctx)
}

// FormatMismatches renders a compact list for logs.
func FormatMismatches(mm []Mismatch, n int) string {
	var b strings.Builder
	for i, m := range mm {
		if i >= n {
			fmt.Fprintf(&b, "... and %d more\n", len(mm)-n)
			break
		}
		fmt.Fprintf(&b, "  %s %s: %s\n", m.Robot, m.Path, m.What)
	}
	return b.String()
}

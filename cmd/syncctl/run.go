// run.go is the command dispatcher. The heavy lifting lives in backend.go and
// in the internal packages; this file only parses, dispatches and formats.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"tunnel-sync/internal/cmdline"
	"tunnel-sync/internal/config"
	"tunnel-sync/internal/demo"
	"tunnel-sync/internal/selftest"
	"tunnel-sync/internal/simnet"
	"tunnel-sync/internal/web"
)

type exitErr struct {
	code int
	err  error
}

func (e *exitErr) Error() string { return e.err.Error() }
func (e *exitErr) Unwrap() error { return e.err }

func exitCode(err error) int {
	var ee *exitErr
	if errors.As(err, &ee) {
		return ee.code
	}
	return 1
}

func run(args []string) error {
	f, err := cmdline.Parse(args)
	if err != nil {
		return &exitErr{2, err}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch f.Mode {
	case "demo-create":
		return runDemoCreate(f)
	case "diff":
		return runDiff(ctx, f)
	case "selftest":
		return runSelftest(ctx, f)
	case "serve", "sync":
		return runServe(ctx, f)
	}
	return &exitErr{2, fmt.Errorf("unknown mode %q", f.Mode)}
}

func corpusLayout(f *cmdline.Flags) demo.Layout {
	return demo.Layout{
		Maps: f.Layout.Maps, MapMB: f.Layout.MapMB, ModelMB: f.Layout.ModelMB,
		SmallN: f.Layout.SmallN, Robots: f.Layout.Robots, RobotMapMB: f.Layout.RobotMapMB,
	}
}

func runDemoCreate(f *cmdline.Flags) error {
	lay := corpusLayout(f)
	c, err := demo.Create(f.Root, f.Seed, lay)
	if err != nil {
		return err
	}
	if err := demo.SeedRobots(c, lay); err != nil {
		return err
	}
	if err := demo.RefreshRows(c); err != nil {
		return err
	}
	var total int64
	for _, r := range c.Rows {
		total += r.Size
	}
	fmt.Printf("demo corpus at %s\n  hub:    %s\n  robots: %s\n  files: %d, bytes: %s\n",
		f.Root, c.HubRoot, filepath.Join(f.Root, "robots"), len(c.Rows), simnet.FormatBytes(total))
	return nil
}

func runDiff(ctx context.Context, f *cmdline.Flags) error {
	be, err := buildBackend(f, true)
	if err != nil {
		return err
	}
	defer be.Close()
	d, err := be.Diff(ctx)
	if err != nil {
		return err
	}
	if f.OutJSON != "" {
		b, _ := json.MarshalIndent(d, "", "  ")
		if err := os.WriteFile(f.OutJSON, b, 0o644); err != nil {
			return err
		}
	}
	var totalNew, totalSize int64
	var differing, missing int
	fmt.Printf("%-10s %-44s %-8s %12s %12s %8s\n", "ROBOT", "PATH", "STATE", "SIZE", "NEW-BYTES", "RATIO")
	for _, r := range d.Rows {
		state := "same"
		if !r.Exists {
			state = "missing"
			missing++
		} else if !r.Same {
			state = "differs"
			differing++
		}
		totalNew += r.NewBytes
		totalSize += r.TotalSize
		fmt.Printf("%-10s %-44s %-8s %12d %12d %7.1f%%\n",
			r.Robot, trim(r.Path, 44), state, r.TotalSize, r.NewBytes, ratioPct(r.NewBytes, r.TotalSize))
	}
	fmt.Printf("\n%d entries, %d differ, %d missing; a real sync would move %s of %s (%.1f%%) — no file data was sent.\n",
		len(d.Rows), differing, missing, simnet.FormatBytes(totalNew), simnet.FormatBytes(totalSize), ratioPct(totalNew, totalSize))
	return nil
}

func trim(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n+3:]
}

func ratioPct(a, b int64) float64 {
	if b == 0 {
		return 0
	}
	return 100 * float64(a) / float64(b)
}

func runSelftest(ctx context.Context, f *cmdline.Flags) error {
	robots := f.RobotNames()
	opt := selftest.Options{
		Root:         f.Root,
		Seed:         f.Seed,
		Layout:       corpusLayout(f),
		Robots:       robots,
		Rounds:       f.Rounds,
		Faults:       f.Faults,
		Spec:         f.Spec,
		BandwidthBps: f.Bandwidth,
		Logf: func(format string, args ...any) {
			if !f.Quiet {
				fmt.Printf(format+"\n", args...)
			}
		},
		HubFactory: func(c config.Config, robots []string) (selftest.Engine, error) {
			return newEngine(c, robots, chunkPolicy(f))
		},
	}
	res, err := selftest.Run(ctx, opt)
	if err != nil {
		return err
	}
	if f.OutJSON != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(f.OutJSON, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write result:", err)
		}
	}
	printSelftest(res)
	if !res.OK {
		return &exitErr{1, errors.New("directories differ after sync")}
	}
	if res.WorstRatio > 0.5 {
		return &exitErr{1, fmt.Errorf("incremental transfer ineffective: worst ratio %.1f%%", res.WorstRatio*100)}
	}
	return nil
}

func printSelftest(res *selftest.Result) {
	fmt.Printf("\n==== 自测结果 (seed %d) ====\n", res.Seed)
	for _, s := range res.Steps {
		status := "OK  "
		if !s.OK {
			status = "FAIL"
		}
		fmt.Printf("轮 %2d [%s] 传输 %8s / 整份 %8s = %6.2f%%  复用 %8s  文件 %3d 变化 %3d 失败 %d  逐字节比对 %5.0fms\n",
			s.Round, status,
			simnet.FormatBytes(s.Summary.TransferBytes),
			simnet.FormatBytes(s.Summary.FullBytes),
			s.Summary.Ratio()*100,
			simnet.FormatBytes(s.Summary.ReusedBytes),
			s.Summary.Files, s.Summary.Changed, s.Summary.Failed,
			s.CompareMs)
		for i, op := range s.EditOps {
			if i == 0 {
				fmt.Printf("        变化: %s", op)
			} else {
				fmt.Printf("; %s", op)
			}
			if i == len(s.EditOps)-1 {
				fmt.Println()
			}
		}
		for _, m := range s.Mismatches {
			fmt.Printf("        不一致 %s %s: %s\n", m.Robot, m.Path, m.What)
		}
	}
	var ratio float64
	if res.TotalFull > 0 {
		ratio = float64(res.TotalTransfer) / float64(res.TotalFull)
	}
	fmt.Printf("总计: 传输 %s / 整份 %s = %.2f%%   最差 %.2f%%   最好 %.2f%%\n",
		simnet.FormatBytes(res.TotalTransfer), simnet.FormatBytes(res.TotalFull),
		ratio*100, res.WorstRatio*100, res.BestRatio*100)
	for _, e := range res.Errors {
		fmt.Println("  错误:", e)
	}
	if res.OK {
		fmt.Println("结果: 每台机器人目录与中心机房逐字节一致 ✓")
	} else {
		fmt.Println("结果: 存在不一致 ✗")
	}
}

func runServe(ctx context.Context, f *cmdline.Flags) error {
	be, err := buildBackend(f, true)
	if err != nil {
		return err
	}
	defer be.Close()
	srv, err := web.New(be)
	if err != nil {
		return err
	}
	addr := f.Addr
	if addr == "" {
		addr = be.Config().HTTPAddr
	}
	fmt.Printf("dashboard: http://%s\n", addr)
	return srv.ListenAndServe(ctx, addr)
}

func chunkPolicy(f *cmdline.Flags) config.ChunkPolicy {
	if f.Spec == "" || f.Spec == "auto" {
		return config.ChunkPolicy{Auto: true}
	}
	return config.ChunkPolicy{Spec: f.Spec}
}

func buildBackend(f *cmdline.Flags, createMissing bool) (*backend, error) {
	cfgPath := f.Config
	if cfgPath == "" {
		cfgPath = filepath.Join(f.Root, "syncctl.json")
	}
	if _, err := os.Stat(cfgPath); err != nil && !createMissing {
		return nil, fmt.Errorf("config %s: %w", cfgPath, err)
	}
	cfg, err := config.Load(cfgPath,
		filepath.Join(f.Root, "hub"),
		filepath.Join(f.Root, "robots"),
		filepath.Join(f.Root, "work"))
	if err != nil {
		return nil, err
	}
	cfg.Robots = f.RobotNames()
	if f.Spec != "" {
		cfg.Chunk = chunkPolicy(f)
	}
	links := map[string]*simnet.Link{}
	for i, name := range cfg.Robots {
		bw := simnet.Budget{
			UpBps: cfg.Bandwidth.UpBps, DownBps: cfg.Bandwidth.DownBps,
			RTT: timeOf(cfg.Bandwidth.RTTms), Chunk: cfg.Bandwidth.Chunk,
		}
		links[name] = simnet.NewLink(name, bw, uint64(f.Seed)+uint64(i+1)*104729)
	}
	return newBackend(cfgPath, *cfg, links)
}

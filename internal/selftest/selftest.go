// Package selftest 端到端自测: 固定种子生成几百 MB 模拟地图/模型,
// 随机做插入/删除/改写/追加/改名/批量小文件修改, 同步过程中随机断网、
// 随机改动源文件, 最后把每台机器人的目录和中心逐字节比对。
package selftest

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"pipesync/internal/core"
	"pipesync/internal/datagen"
)

// Options 自测参数。
type Options struct {
	Dir          string // 工作目录(会清空重建)
	Robots       int
	Seed         int64
	Scale        float64 // 数据规模系数, 1.0 约 315MB
	BandwidthBps int64
	DropProb     float64
}

func logf(format string, args ...any) {
	fmt.Printf("[selftest "+time.Now().Format("15:04:05")+"] "+format+"\n", args...)
}

// Run 执行自测, 全部通过返回 nil。
func Run(o Options) error {
	if o.Robots <= 0 {
		o.Robots = 4
	}
	if o.Seed == 0 {
		o.Seed = 42
	}
	if o.Scale <= 0 {
		o.Scale = 1
	}
	if o.BandwidthBps <= 0 {
		o.BandwidthBps = 100 << 20
	}
	var failures []string
	fail := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		failures = append(failures, msg)
		logf("❌ %s", msg)
	}

	root := o.Dir
	os.RemoveAll(root)
	os.MkdirAll(root, 0o755)
	center := filepath.Join(root, "center")

	logf("生成模拟地图/模型数据 (seed=%d, scale=%.2f)...", o.Seed, o.Scale)
	t0 := time.Now()
	if err := datagen.Generate(center, o.Seed, o.Scale); err != nil {
		return err
	}
	logf("数据生成完成, 耗时 %v", time.Since(t0).Round(time.Millisecond))

	// 机器人拿到旧版本快照
	var robotDirs []string
	for i := 0; i < o.Robots; i++ {
		rd := filepath.Join(root, fmt.Sprintf("robot%d", i+1))
		if err := copyTree(center, rd); err != nil {
			return err
		}
		robotDirs = append(robotDirs, rd)
	}
	// robot-2 上放一个中心没有的过期文件, 验证 deleteExtra
	if err := os.WriteFile(filepath.Join(robotDirs[1], "old_junk.bin"), make([]byte, 1<<20), 0o644); err != nil {
		return err
	}

	// 中心演进到新版本
	for _, l := range datagen.MutateBig(center, o.Seed+1) {
		logf("源站变更: %s", l)
	}

	cfg := &core.Config{
		CenterDir:    center,
		RobotDirs:    robotDirs,
		ChunkSize:    0, // 自动块大小
		BandwidthBps: o.BandwidthBps,
		DropProb:     o.DropProb,
		Exclude:      []string{"cache/*", "*.tmp"},
		DeleteExtra:  true,
	}
	cfgPath := filepath.Join(root, "config.json")
	if err := core.SaveConfig(cfgPath, cfg); err != nil {
		return err
	}
	mgr := core.NewManager(cfg, cfgPath)
	ctx := context.Background()

	// ---- 1. 仅比对模式: 列出差异且不得改动机器人 ----
	logf("第 1 步: 仅比对(dry-run)...")
	snapBefore := hashRobotTrees(robotDirs)
	drySum, err := mgr.RunPass(ctx, true)
	if err != nil {
		return err
	}
	diffCount := 0
	var dryDiffBytes int64
	for _, rr := range drySum.Robots {
		for _, f := range rr.Files {
			if f.Action == "diff" {
				diffCount++
				dryDiffBytes += f.LiteralBytes
			}
		}
	}
	logf("dry-run: 每台机器人 %d 个文件不一致, 差异内容约 %s/台", diffCount/o.Robots, fmtB(dryDiffBytes/int64(o.Robots)))
	if diffCount == 0 {
		fail("dry-run 没有列出任何差异")
	}
	snapAfter := hashRobotTrees(robotDirs)
	if !snapEqual(snapBefore, snapAfter) {
		fail("dry-run 改动了机器人目录")
	} else {
		logf("dry-run 未改动任何机器人文件 ✓")
	}

	// ---- 2. 正式同步: 过程中随机断网 + 随机改源文件 ----
	logf("第 2 步: 正式同步 (限速 %s/s/台, 断网概率 %.0f%%, 同步中随机改源文件)...",
		fmtB(o.BandwidthBps), o.DropProb*100)
	stop := make(chan struct{})
	var mwg sync.WaitGroup
	mwg.Add(1)
	go func() {
		defer mwg.Done()
		rng := rand.New(rand.NewSource(o.Seed + 2))
		tk := time.NewTicker(120 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
				datagen.MutateSmall(center, rng)
			}
		}
	}()

	var lastSum *core.SyncSummary
	clean := false
	for i := 0; i < 15 && !clean; i++ {
		sum, err := mgr.RunPass(ctx, false)
		if err != nil {
			return err
		}
		lastSum = sum
		changes, fails := countChanges(sum)
		logf("第 %d 轮同步: 变化 %d 个文件/台, 失败 %d, 耗时 %v", i+1, changes/o.Robots, fails, time.Duration(sum.DurationMs)*time.Millisecond)
		if i == 1 {
			close(stop) // 两轮后停止改动源文件
		}
		if i >= 2 && changes == 0 && fails == 0 {
			clean = true
		}
	}
	mwg.Wait()
	if !clean {
		fail("同步未收敛(15 轮内没有得到干净的一轮)")
	}

	// ---- 3. 排除规则热更新 ----
	logf("第 3 步: 修改排除规则, 验证下一轮按新规则处理...")
	datagen.MutateSmall(center, rand.New(rand.NewSource(o.Seed+3))) // 改一些文件
	// 把 site_001.json 加入排除, 并单独改它
	cfg.Exclude = append(cfg.Exclude, "config/site_001.json")
	if err := core.SaveConfig(cfgPath, cfg); err != nil {
		return err
	}
	target := filepath.Join(center, "config", "site_001.json")
	b, _ := os.ReadFile(target)
	b[0] ^= 0xff
	os.WriteFile(target, b, 0o644)
	if _, err := mgr.RunPass(ctx, false); err != nil {
		return err
	}
	centerHash, _ := fileMD5(target)
	robotHash, _ := fileMD5(filepath.Join(robotDirs[0], "config", "site_001.json"))
	if centerHash == robotHash {
		fail("排除规则热更新未生效: site_001.json 仍被同步")
	} else {
		logf("新排除规则生效: site_001.json 未被同步 ✓")
	}
	// 撤销排除, 再同步应恢复一致
	cfg.Exclude = cfg.Exclude[:len(cfg.Exclude)-1]
	if err := core.SaveConfig(cfgPath, cfg); err != nil {
		return err
	}
	if _, err := mgr.RunPass(ctx, false); err != nil {
		return err
	}
	robotHash, _ = fileMD5(filepath.Join(robotDirs[0], "config", "site_001.json"))
	centerHash, _ = fileMD5(target)
	if centerHash != robotHash {
		fail("撤销排除后 site_001.json 未恢复同步")
	}

	// ---- 4. 固定块大小 ----
	logf("第 4 步: 固定块大小 32KB 同步一轮...")
	cfg.ChunkSize = 32768
	if err := core.SaveConfig(cfgPath, cfg); err != nil {
		return err
	}
	l3 := filepath.Join(center, "maps", "level3.pcd")
	b3, _ := os.ReadFile(l3)
	os.WriteFile(l3, append(b3, make([]byte, 1<<20)...), 0o644)
	fixedSum, err := mgr.RunPass(ctx, false)
	if err != nil {
		return err
	}
	foundFixed := false
	for _, rr := range fixedSum.Robots {
		for _, f := range rr.Files {
			if f.Path == "maps/level3.pcd" && f.Action == "ok" {
				foundFixed = true
				if f.Chunk != 32768 {
					fail("固定块大小未生效: got %d", f.Chunk)
				}
			}
		}
	}
	if !foundFixed {
		fail("固定块大小轮次中 level3.pcd 未同步")
	}
	cfg.ChunkSize = 0
	if err := core.SaveConfig(cfgPath, cfg); err != nil {
		return err
	}

	// ---- 5. 逐字节比对 ----
	logf("第 5 步: 逐字节比对每台机器人与中心...")
	for i, rd := range robotDirs {
		if err := verifyDirs(center, rd, cfg.Exclude, cfg.DeleteExtra); err != nil {
			fail("robot-%d 与中心不一致: %v", i+1, err)
		}
	}
	if len(failures) == 0 {
		logf("逐字节比对: 全部 %d 台机器人与中心一致 ✓", o.Robots)
	}

	// ---- 6. 各项功能断言 ----
	// 多余文件已删除
	if _, err := os.Stat(filepath.Join(robotDirs[1], "old_junk.bin")); err == nil {
		fail("deleteExtra=true 但 old_junk.bin 未被删除")
	}
	// 改名结果
	if _, err := os.Stat(filepath.Join(robotDirs[0], "models", "segment_v1_1.bin")); err != nil {
		fail("改名后的 segment_v1_1.bin 未同步到机器人")
	}
	if _, err := os.Stat(filepath.Join(robotDirs[0], "models", "segment_v1.bin")); err == nil {
		fail("改名前的 segment_v1.bin 应被删除(deleteExtra)")
	}
	// 排除的文件没被同步(机器人上还是旧内容)
	cCache, _ := fileMD5(filepath.Join(center, "cache", "temp.dat"))
	rCache, _ := fileMD5(filepath.Join(robotDirs[0], "cache", "temp.dat"))
	if cCache == rCache {
		fail("cache/temp.dat 命中排除规则却被同步了")
	}
	// 跨文件借用: detector_v2.bin 应以 detector_v1.bin 为基准
	v2ok := false
	level1ok := false
	var level1MaxLit, level1Size int64
	var level1Chunk int
	for _, rec := range mgr.Stats.History("", "") {
		if rec.Path == "models/detector_v2.bin" && rec.Action == "ok" && rec.Basis == "models/detector_v1.bin" && !v2ok {
			v2ok = true
			if rec.ReusedBytes < rec.Size/2 {
				fail("detector_v2.bin 复用比例过低: %s/%s", fmtB(rec.ReusedBytes), fmtB(rec.Size))
			} else {
				logf("新版模型借用旧版: detector_v2.bin 复用 detector_v1.bin 的 %s (%.0f%%), 只新传 %s ✓",
					fmtB(rec.ReusedBytes), 100*float64(rec.ReusedBytes)/float64(rec.Size), fmtB(rec.LiteralBytes))
			}
		}
		if rec.Path == "maps/level1.pcd" && rec.Action == "ok" && rec.Basis == "maps/level1.pcd" {
			if rec.LiteralBytes > level1MaxLit {
				level1MaxLit, level1Size, level1Chunk = rec.LiteralBytes, rec.Size, rec.Chunk
			}
		}
	}
	// level1 的改动是"插入 2MB + 改写 1MB"(可能外加同步中追加的 256KB),
	// 差分传输量不应超过改动量 + 少量边界块, 否则说明后面的内容被整体重传了
	if level1MaxLit > 0 {
		level1ok = true
		budget := int64(3*1024*1024+256*1024) + int64(level1Chunk)*4
		if level1MaxLit > budget {
			fail("level1.pcd 中间插入后传输量过大: %s (预算 %s, 文件 %s) —— 后半个文件可能被重传",
				fmtB(level1MaxLit), fmtB(budget), fmtB(level1Size))
		} else {
			logf("中间插入 2MB+改写 1MB 后, level1.pcd 最多只传了 %s / %s (%.1f%%) ✓",
				fmtB(level1MaxLit), fmtB(level1Size), 100*float64(level1MaxLit)/float64(level1Size))
		}
	}
	if !v2ok {
		fail("未找到 detector_v2.bin 的同步记录")
	}
	if !level1ok {
		fail("未找到 level1.pcd 的差分同步记录")
	}

	// ---- 7. 传输量统计 ----
	centerFiles, _ := core.ScanDir(center, cfg.Exclude)
	var full int64
	for _, fm := range centerFiles {
		full += fm.Size
	}
	var totalSent int64
	for _, r := range mgr.Robots {
		totalSent += r.Link.Total()
	}
	ratio := float64(totalSent) / float64(full*int64(o.Robots))
	logf("传输统计: 实际共传 %s, 整份传输需 %s(%s×%d台), 比值 %.1f%%",
		fmtB(totalSent), fmtB(full*int64(o.Robots)), fmtB(full), o.Robots, ratio*100)
	if ratio > 0.5 {
		fail("传输量比值过高: %.1f%%", ratio*100)
	}

	// ---- 8. 块大小对比 ----
	logf("第 6 步: 块大小对比 (maps/level1.pcd)...")
	bench, err := mgr.ChunkBench("maps/level1.pcd", []int{4096, 16384, 65536, 262144, 1048576})
	if err != nil {
		fail("ChunkBench: %v", err)
	} else {
		for _, r := range bench {
			logf("  块 %8s: 块数 %6d, 签名 %8s, 需新传 %9s, 合计 %9s, 签名耗时 %4dms, 匹配耗时 %5dms",
				fmtB(int64(r.Chunk)), r.Blocks, fmtB(r.SigBytes), fmtB(r.LiteralBytes), fmtB(r.TotalBytes), r.SigMs, r.MatchMs)
		}
		if bench[0].SigBytes <= bench[len(bench)-1].SigBytes {
			fail("块越大签名字节应越少")
		}
	}

	// ---- 9. 导出报告 ----
	finalSum := mgr.Stats.LatestSync()
	reportPath := filepath.Join(root, "report.json")
	rb, _ := json.MarshalIndent(finalSum, "", "  ")
	if err := os.WriteFile(reportPath, rb, 0o644); err != nil {
		fail("导出报告失败: %v", err)
	} else {
		okEntry := false
		for _, rr := range finalSum.Robots {
			for _, f := range rr.Files {
				if f.Action == "ok" && f.BeforeMD5 != "" && f.AfterMD5 != "" {
					okEntry = true
				}
			}
		}
		if !okEntry {
			fail("报告中缺少同步前后校验值")
		}
		logf("报告已导出: %s (含每台机器人每个文件同步前后的大小和校验值)", reportPath)
	}

	// ---- 10. 最慢的文件 ----
	hist := mgr.Stats.History("", "")
	sort.Slice(hist, func(i, j int) bool { return hist[i].DurationMs > hist[j].DurationMs })
	logf("最慢的 3 个文件同步:")
	for i := 0; i < 3 && i < len(hist); i++ {
		logf("  %s %s: %dms (传 %s)", hist[i].Robot, hist[i].Path, hist[i].DurationMs, fmtB(hist[i].SentBytes))
	}

	// ---- 汇总 ----
	fmt.Println()
	if len(failures) > 0 {
		fmt.Printf("==== 自测失败 (%d 项) ====\n", len(failures))
		for _, f := range failures {
			fmt.Println("  ❌ " + f)
		}
		return fmt.Errorf("%d 项断言失败", len(failures))
	}
	fmt.Println("==== 自测全部通过 ✓ ====")
	fmt.Printf("  机器人数量:      %d\n", o.Robots)
	fmt.Printf("  中心数据量:      %s\n", fmtB(full))
	fmt.Printf("  实际传输总量:    %s (整份的 %.1f%%)\n", fmtB(totalSent), ratio*100)
	fmt.Printf("  同步轮数:        %d\n", lastSum.ID)
	fmt.Printf("  数据目录:        %s\n", root)
	return nil
}

// countChanges 统计一轮同步中每台机器人的变化数和失败数。
func countChanges(sum *core.SyncSummary) (changes, fails int) {
	for _, rr := range sum.Robots {
		for _, f := range rr.Files {
			switch f.Action {
			case "ok", "deleted":
				changes++
			case "failed":
				fails++
			}
		}
	}
	return changes, fails
}

// verifyDirs 逐字节比对机器人目录和中心目录(遵守排除规则和 deleteExtra)。
func verifyDirs(centerDir, robotDir string, excludes []string, deleteExtra bool) error {
	cf, err := core.ScanDir(centerDir, excludes)
	if err != nil {
		return err
	}
	rf, err := core.ScanDir(robotDir, excludes)
	if err != nil {
		return err
	}
	for p, cm := range cf {
		rm, ok := rf[p]
		if !ok {
			return fmt.Errorf("缺少文件 %s", p)
		}
		if rm.Size != cm.Size {
			return fmt.Errorf("%s 大小不一致: %d != %d", p, rm.Size, cm.Size)
		}
		ch, _ := fileMD5(filepath.Join(centerDir, filepath.FromSlash(p)))
		rh, _ := fileMD5(filepath.Join(robotDir, filepath.FromSlash(p)))
		if ch != rh {
			return fmt.Errorf("%s 内容不一致", p)
		}
	}
	if deleteExtra {
		for p := range rf {
			if _, ok := cf[p]; !ok {
				return fmt.Errorf("机器人多出文件 %s", p)
			}
		}
	}
	return nil
}

func fileMD5(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := md5.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func copyTree(src, dst string) error {
	return filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		to := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(to, 0o755)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.Create(to)
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	})
}

// hashRobotTrees 对所有机器人目录计算 (路径->MD5), 用于验证 dry-run 无副作用。
func hashRobotTrees(dirs []string) []map[string]string {
	out := make([]map[string]string, len(dirs))
	for i, d := range dirs {
		m := map[string]string{}
		files, _ := core.ScanDir(d, nil)
		for p := range files {
			h, _ := fileMD5(filepath.Join(d, filepath.FromSlash(p)))
			m[p] = h
		}
		out[i] = m
	}
	return out
}

func snapEqual(a, b []map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for k, v := range a[i] {
			if b[i][k] != v {
				return false
			}
		}
	}
	return true
}

func fmtB(n int64) string {
	const u = "KMGT"
	if n < 1024 {
		return fmt.Sprintf("%dB", n)
	}
	f := float64(n)
	i := -1
	for f >= 1024 && i < 3 {
		f /= 1024
		i++
	}
	return fmt.Sprintf("%.1f%cB", f, u[i])
}

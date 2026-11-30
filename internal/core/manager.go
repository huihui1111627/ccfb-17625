package core

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"pipesync/internal/delta"
	"pipesync/internal/simnet"
)

// Robot 一台巡检机器人(进程内模拟), 有自己的目录和一条限速链路。
type Robot struct {
	ID   string
	Dir  string
	Link *simnet.Link

	mu      sync.Mutex
	state   string
	curFile string
}

func (r *Robot) setState(s, f string) {
	r.mu.Lock()
	r.state, r.curFile = s, f
	r.mu.Unlock()
}

// Status 当前状态和正在处理的文件。
func (r *Robot) Status() (string, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state, r.curFile
}

// Manager 同步管理器: 中心机房目录 -> 各机器人目录。
type Manager struct {
	cfgPath string
	cfgMu   sync.Mutex
	cfg     *Config
	cfgMod  time.Time

	Robots []*Robot
	Stats  *Stats
	Hashes *HashCache

	running int32
	seq     int64
}

// NewManager 创建管理器; cfgPath 非空时每轮同步前检查配置文件是否被修改并热加载。
func NewManager(cfg *Config, cfgPath string) *Manager {
	m := &Manager{cfgPath: cfgPath, cfg: cfg, Stats: NewStats(), Hashes: NewHashCache()}
	for i, d := range cfg.RobotDirs {
		os.MkdirAll(d, 0o755)
		m.Robots = append(m.Robots, &Robot{
			ID:   fmt.Sprintf("robot-%d", i+1),
			Dir:  d,
			Link: simnet.NewLink(cfg.BandwidthBps, cfg.DropProb, int64(i+1)*7919),
		})
	}
	return m
}

// Config 当前配置(若配置文件被修改则热加载, 排除规则等下一轮同步生效)。
func (m *Manager) Config() *Config {
	m.cfgMu.Lock()
	defer m.cfgMu.Unlock()
	if m.cfgPath != "" {
		if st, err := os.Stat(m.cfgPath); err == nil && st.ModTime().After(m.cfgMod) {
			if c, err := LoadConfig(m.cfgPath); err == nil {
				m.cfg = c
				m.cfgMod = st.ModTime()
			}
		}
	}
	return m.cfg
}

// UpdateConfig 更新配置并写回文件。
func (m *Manager) UpdateConfig(c *Config) error {
	if c.CenterDir == "" {
		return fmt.Errorf("centerDir 不能为空")
	}
	m.cfgMu.Lock()
	m.cfg = c
	if m.cfgPath != "" {
		if st, err := os.Stat(m.cfgPath); err == nil {
			m.cfgMod = st.ModTime()
		}
	}
	m.cfgMu.Unlock()
	if m.cfgPath != "" {
		return SaveConfig(m.cfgPath, c)
	}
	return nil
}

// Running 是否有一轮同步正在进行。
func (m *Manager) Running() bool { return atomic.LoadInt32(&m.running) == 1 }

// ErrBusy 已有同步在进行。
var ErrBusy = fmt.Errorf("已有同步任务在进行中")

// RunPass 执行一轮同步。dry=true 时只比对不传数据, 列出差异。
func (m *Manager) RunPass(ctx context.Context, dry bool) (*SyncSummary, error) {
	if !atomic.CompareAndSwapInt32(&m.running, 0, 1) {
		return nil, ErrBusy
	}
	defer atomic.StoreInt32(&m.running, 0)

	cfg := m.Config()
	m.seq++
	sum := &SyncSummary{ID: m.seq, Started: time.Now(), Dry: dry}

	centerFiles, err := ScanDir(cfg.CenterDir, cfg.Exclude)
	if err != nil {
		return nil, err
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, r := range m.Robots {
		wg.Add(1)
		go func(r *Robot) {
			defer wg.Done()
			rr := m.syncRobot(ctx, cfg, r, centerFiles, dry)
			mu.Lock()
			sum.Robots = append(sum.Robots, *rr)
			mu.Unlock()
		}(r)
	}
	wg.Wait()
	sort.Slice(sum.Robots, func(i, j int) bool { return sum.Robots[i].Robot < sum.Robots[j].Robot })
	sum.DurationMs = time.Since(sum.Started).Milliseconds()
	m.Stats.AddSync(sum)
	return sum, nil
}

func (m *Manager) syncRobot(ctx context.Context, cfg *Config, r *Robot, centerFiles map[string]FileMeta, dry bool) *RobotReport {
	rep := &RobotReport{Robot: r.ID}
	t0 := time.Now()
	r.setState("扫描本地文件", "")
	defer r.setState("空闲", "")

	robotFiles, _ := ScanDir(r.Dir, nil)
	startBytes := r.Link.Total()

	// 同步前快照: 报告里"同步前的大小和校验值"
	beforeSize := map[string]int64{}
	beforeMD5 := map[string]string{}
	for p, rm := range robotFiles {
		_, inCenter := centerFiles[p]
		if inCenter || !MatchAny(cfg.Exclude, p) {
			beforeSize[p] = rm.Size
			if s, ok := m.Hashes.Get(filepath.Join(r.Dir, filepath.FromSlash(p)), rm); ok {
				beforeMD5[p] = s
			}
		}
	}

	// 逐个同步中心文件
	paths := make([]string, 0, len(centerFiles))
	for p := range centerFiles {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		if ctx.Err() != nil {
			break
		}
		fe := m.syncOneFile(cfg, r, centerFiles[p], robotFiles, dry)
		fe.BeforeSize = beforeSize[p]
		fe.BeforeMD5 = beforeMD5[p]
		rep.Files = append(rep.Files, *fe)
		if fe.Action != "unchanged" {
			m.Stats.AddRecord(m.seq, r.ID, *fe)
		}
	}

	// 机器人本地多出来的文件: 按配置删除或保留
	extraPaths := make([]string, 0)
	for p := range robotFiles {
		if _, ok := centerFiles[p]; !ok && !MatchAny(cfg.Exclude, p) {
			extraPaths = append(extraPaths, p)
		}
	}
	sort.Strings(extraPaths)
	for _, p := range extraPaths {
		fe := FileEntry{
			Path: p, Size: beforeSize[p],
			BeforeSize: beforeSize[p], BeforeMD5: beforeMD5[p],
		}
		switch {
		case dry && cfg.DeleteExtra:
			fe.Action = "would-delete"
		case dry:
			fe.Action = "kept"
		case cfg.DeleteExtra:
			if err := os.Remove(filepath.Join(r.Dir, filepath.FromSlash(p))); err == nil {
				fe.Action = "deleted"
			} else {
				fe.Action = "failed"
				fe.Error = err.Error()
			}
		default:
			fe.Action = "kept"
		}
		rep.Files = append(rep.Files, fe)
		if fe.Action != "kept" {
			m.Stats.AddRecord(m.seq, r.ID, fe)
		}
	}

	// 同步后快照: 报告里"同步后的大小和校验值"
	afterFiles, _ := ScanDir(r.Dir, nil)
	for i := range rep.Files {
		fe := &rep.Files[i]
		if am, ok := afterFiles[fe.Path]; ok {
			fe.AfterSize = am.Size
			if s, ok := m.Hashes.Get(filepath.Join(r.Dir, filepath.FromSlash(fe.Path)), am); ok {
				fe.AfterMD5 = s
			}
		}
	}

	rep.BytesSent = r.Link.Total() - startBytes
	rep.DurationMs = time.Since(t0).Milliseconds()
	return rep
}

// syncOneFile 同步单个文件: 机器人发签名 -> 中心算差分 -> 限速链路传输 -> 机器人落盘校验。
func (m *Manager) syncOneFile(cfg *Config, r *Robot, fm FileMeta, robotFiles map[string]FileMeta, dry bool) *FileEntry {
	fe := &FileEntry{Path: fm.Path, Size: fm.Size}
	t0 := time.Now()
	robotPath := filepath.Join(r.Dir, filepath.FromSlash(fm.Path))
	centerPath := filepath.Join(cfg.CenterDir, filepath.FromSlash(fm.Path))

	// 未变化快速判定: 大小一致且内容哈希一致
	if rm, ok := robotFiles[fm.Path]; ok && rm.Size == fm.Size {
		ch, ok1 := m.Hashes.Get(centerPath, fm)
		rh, ok2 := m.Hashes.Get(robotPath, rm)
		if ok1 && ok2 && ch == rh {
			fe.Action = "unchanged"
			return fe
		}
	}

	r.setState("同步中", fm.Path)

	// 选择基准文件: 优先同路径旧文件; 没有则在机器人本地找最相似的文件
	// (例如新版模型 detector_v2.bin 借用旧版 detector_v1.bin, 或改名前的旧文件)。
	basisPath := ""
	if _, err := os.Stat(robotPath); err == nil {
		basisPath = robotPath
	} else {
		basisPath = findBasis(r.Dir, robotFiles, fm)
	}
	if basisPath != "" {
		fe.Basis, _ = filepath.Rel(r.Dir, basisPath)
		fe.Basis = filepath.ToSlash(fe.Basis)
	}

	chunk := cfg.ChunkSize
	if chunk <= 0 {
		chunk = delta.AutoChunk(fm.Size)
	}
	fe.Chunk = chunk

	// 机器人侧: 对基准文件生成签名(流式, 不把大文件读进内存)
	t := time.Now()
	var sig *delta.Signature
	var basisSize int64
	if basisPath != "" {
		if bf, err := os.Open(basisPath); err == nil {
			if st, serr := bf.Stat(); serr == nil {
				basisSize = st.Size()
			}
			sig, err = delta.SignReader(bf, chunk)
			bf.Close()
			if err != nil {
				sig = nil
			}
		}
	}
	if sig == nil {
		sig = &delta.Signature{Chunk: chunk}
	}
	fe.SigMs = time.Since(t).Milliseconds()
	fe.SigBytes = sig.EncodedLen()

	// 机器人 -> 中心: 传签名(断网则重传一次)
	if err := r.Link.Send(fe.SigBytes); err != nil {
		fe.Retries++
		if err := r.Link.Send(fe.SigBytes); err != nil {
			fe.Action = "failed"
			fe.Error = "签名传输被中断"
			fe.DurationMs = time.Since(t0).Milliseconds()
			return fe
		}
	}

	// 中心侧: 读取源文件快照并计算差分
	src, err := os.ReadFile(centerPath)
	if err != nil {
		fe.Action = "failed"
		fe.Error = err.Error()
		fe.DurationMs = time.Since(t0).Milliseconds()
		return fe
	}
	srcSum := md5.Sum(src)
	m.Hashes.Put(centerPath, FileMeta{Path: fm.Path, Size: int64(len(src)), Mtime: fm.Mtime}, hex.EncodeToString(srcSum[:]))

	t = time.Now()
	ops := delta.Match(sig, src)
	fe.MatchMs = time.Since(t).Milliseconds()
	for _, op := range ops {
		if !op.Copy {
			fe.LiteralBytes += int64(len(op.Literal))
		}
	}
	fe.Size = int64(len(src))
	fe.ReusedBytes = fe.Size - fe.LiteralBytes
	if len(ops) <= 4096 {
		fe.Segs = segsFromOps(ops, sig)
	}

	if dry {
		// 仅比对: 不传文件数据
		fe.Action = "diff"
		fe.SentBytes = fe.SigBytes
		fe.DurationMs = time.Since(t0).Milliseconds()
		return fe
	}

	// 中心 -> 机器人: 传差分(断网自动重传, 最多 5 次)
	payload := delta.EncodedOpsSize(ops) + 64 // 64 字节头部(路径/大小/校验值/块大小等)
	var sendErr error
	for attempt := 0; attempt < 5; attempt++ {
		if sendErr = r.Link.Send(payload); sendErr == nil {
			break
		}
		fe.Retries++
	}
	if sendErr != nil {
		fe.Action = "failed"
		fe.Error = "传输被中断(断网), 下轮重试"
		fe.DurationMs = time.Since(t0).Milliseconds()
		return fe
	}

	// 机器人侧: 用基准文件 + 差分操作拼出新文件, 校验后原子替换
	if err := applyOps(robotPath, basisPath, basisSize, ops, chunk, srcSum, fm.Mtime); err != nil {
		fe.Action = "failed"
		fe.Error = err.Error()
		fe.DurationMs = time.Since(t0).Milliseconds()
		return fe
	}
	m.Hashes.Put(robotPath, FileMeta{Path: fm.Path, Size: fe.Size, Mtime: fm.Mtime}, hex.EncodeToString(srcSum[:]))

	fe.Action = "ok"
	fe.SentBytes = fe.SigBytes + payload
	fe.DurationMs = time.Since(t0).Milliseconds()
	return fe
}

// applyOps 机器人把差分应用到基准文件上, 生成新文件并校验 MD5。
func applyOps(robotPath, basisPath string, basisSize int64, ops []delta.Op, chunk int, expect [16]byte, mtime int64) error {
	var basis *os.File
	if basisPath != "" {
		var err error
		basis, err = os.Open(basisPath)
		if err != nil {
			return err
		}
		defer basis.Close()
	}
	if err := os.MkdirAll(filepath.Dir(robotPath), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(robotPath), ".sync-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	h := md5.New()
	w := io.MultiWriter(tmp, h)
	err = delta.Apply(basis, basisSize, ops, chunk, w)
	cerr := tmp.Close()
	if err == nil {
		err = cerr
	}
	if err == nil && !bytes.Equal(h.Sum(nil), expect[:]) {
		err = fmt.Errorf("校验和不一致, 丢弃重建结果")
	}
	if err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, robotPath); err != nil {
		os.Remove(tmpName)
		return err
	}
	os.Chtimes(robotPath, time.Now(), time.Unix(0, mtime))
	return nil
}

// segsFromOps 把操作序列转成新文件坐标下的块分布(供网页画横条)。
func segsFromOps(ops []delta.Op, sig *delta.Signature) []BlockSeg {
	var segs []BlockSeg
	var off int64
	for _, op := range ops {
		if op.Copy {
			n := int64(sig.Chunk)
			if rem := sig.Size - int64(op.Block)*int64(sig.Chunk); rem < n {
				n = rem
			}
			segs = append(segs, BlockSeg{Off: off, Len: n, Reused: true})
			off += n
		} else {
			segs = append(segs, BlockSeg{Off: off, Len: int64(len(op.Literal))})
			off += int64(len(op.Literal))
		}
	}
	return segs
}

// findBasis 在机器人本地文件中找与目标文件最相似的一个作为差分基准。
func findBasis(robotDir string, robotFiles map[string]FileMeta, fm FileMeta) string {
	best := ""
	bestScore := 3.0
	for p, rm := range robotFiles {
		if p == fm.Path || rm.Size == 0 {
			continue
		}
		s := simScore(fm.Path, p, fm.Size, rm.Size)
		if s > bestScore {
			bestScore = s
			best = p
		}
	}
	if best == "" {
		return ""
	}
	return filepath.Join(robotDir, filepath.FromSlash(best))
}

// simScore 路径相似度: 共同词元*2 + 同扩展名*1 + 大小接近度。
func simScore(a, b string, sa, sb int64) float64 {
	ta := tokens(a)
	tb := tokens(b)
	shared := 0
	for t := range ta {
		if tb[t] {
			shared++
		}
	}
	score := 2.0 * float64(shared)
	if filepath.Ext(a) == filepath.Ext(b) {
		score += 1
	}
	if sa > 0 && sb > 0 {
		lo, hi := sa, sb
		if lo > hi {
			lo, hi = hi, lo
		}
		score += float64(lo) / float64(hi)
	}
	return score
}

func tokens(p string) map[string]bool {
	out := map[string]bool{}
	var cur []rune
	flush := func() {
		if len(cur) > 0 {
			out[strings.ToLower(string(cur))] = true
			cur = nil
		}
	}
	for _, r := range p {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur = append(cur, r)
		} else {
			flush()
		}
	}
	flush()
	return out
}

// RobotStatus 机器人实时状态(供网页)。
type RobotStatus struct {
	ID         string  `json:"id"`
	State      string  `json:"state"`
	File       string  `json:"file"`
	SpeedBps   float64 `json:"speedBps"`
	TotalBytes int64   `json:"totalBytes"`
}

// Overview 全局实时状态。
type Overview struct {
	Running   bool          `json:"running"`
	Seq       int64         `json:"seq"`
	Robots    []RobotStatus `json:"robots"`
	LastSync  int64         `json:"lastSyncId"`
	LastDry   bool          `json:"lastDry"`
	LastMs    int64         `json:"lastMs"`
	Config    *Config       `json:"config"`
}

// Overview 当前状态快照。
func (m *Manager) Overview() Overview {
	ov := Overview{Running: m.Running(), Seq: m.seq, Config: m.Config()}
	for _, r := range m.Robots {
		st, f := r.Status()
		ov.Robots = append(ov.Robots, RobotStatus{
			ID: r.ID, State: st, File: f,
			SpeedBps: r.Link.Speed(), TotalBytes: r.Link.Total(),
		})
	}
	if ls := m.Stats.LatestSync(); ls != nil {
		ov.LastSync = ls.ID
		ov.LastDry = ls.Dry
		ov.LastMs = ls.DurationMs
	}
	return ov
}

// CenterFiles 中心目录当前文件列表(供网页选择)。
func (m *Manager) CenterFiles() ([]FileMeta, error) {
	cfg := m.Config()
	files, err := ScanDir(cfg.CenterDir, cfg.Exclude)
	if err != nil {
		return nil, err
	}
	out := make([]FileMeta, 0, len(files))
	for _, fm := range files {
		out = append(out, fm)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// BenchResult 一种块大小下的比对结果(传输量 + 计算耗时)。
type BenchResult struct {
	Chunk        int   `json:"chunk"`
	Blocks       int   `json:"blocks"`
	SigBytes     int64 `json:"sigBytes"`
	LiteralBytes int64 `json:"literalBytes"`
	TotalBytes   int64 `json:"totalBytes"`
	SigMs        int64 `json:"sigMs"`
	MatchMs      int64 `json:"matchMs"`
}

// ChunkBench 对某个文件用多种块大小做比对(以 robot-1 的本地文件为基准),
// 对比不同块大小下的传输量和计算耗时。
func (m *Manager) ChunkBench(relPath string, sizes []int) ([]BenchResult, error) {
	cfg := m.Config()
	src, err := os.ReadFile(filepath.Join(cfg.CenterDir, filepath.FromSlash(relPath)))
	if err != nil {
		return nil, err
	}
	if len(m.Robots) == 0 {
		return nil, fmt.Errorf("没有机器人")
	}
	r := m.Robots[0]
	robotFiles, _ := ScanDir(r.Dir, nil)
	fm := FileMeta{Path: relPath, Size: int64(len(src))}
	basisPath := filepath.Join(r.Dir, filepath.FromSlash(relPath))
	if _, ok := robotFiles[relPath]; !ok {
		basisPath = findBasis(r.Dir, robotFiles, fm)
	}
	var results []BenchResult
	for _, c := range sizes {
		t := time.Now()
		var sig *delta.Signature
		if basisPath != "" {
			if bf, err := os.Open(basisPath); err == nil {
				sig, _ = delta.SignReader(bf, c)
				bf.Close()
			}
		}
		if sig == nil {
			sig = &delta.Signature{Chunk: c}
		}
		sigMs := time.Since(t).Milliseconds()
		t = time.Now()
		ops := delta.Match(sig, src)
		matchMs := time.Since(t).Milliseconds()
		var lit int64
		for _, op := range ops {
			if !op.Copy {
				lit += int64(len(op.Literal))
			}
		}
		results = append(results, BenchResult{
			Chunk: c, Blocks: len(sig.Blocks),
			SigBytes: sig.EncodedLen(), LiteralBytes: lit,
			TotalBytes: lit + sig.EncodedLen(),
			SigMs: sigMs, MatchMs: matchMs,
		})
	}
	return results, nil
}

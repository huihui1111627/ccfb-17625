package core

import (
	"sync"
	"time"
)

// BlockSeg 新文件里的一段: Reused=true 表示该段用机器人本地基准文件的块拼出,
// false 表示这段是实际通过网络新传的。
type BlockSeg struct {
	Off    int64 `json:"off"`
	Len    int64 `json:"len"`
	Reused bool  `json:"reused"`
}

// FileEntry 一台机器人一个文件在一轮同步中的记录。
type FileEntry struct {
	SyncID   int64  `json:"syncId"`
	Robot    string `json:"robot"`
	Path     string `json:"path"`
	Action   string `json:"action"` // unchanged/ok/failed/diff/deleted/would-delete/kept
	Size     int64  `json:"size"`
	Basis    string `json:"basis,omitempty"` // 复用了哪个本地文件(空=无基准, 全量新传)
	Chunk    int    `json:"chunk,omitempty"`

	BeforeSize int64  `json:"beforeSize"`
	BeforeMD5  string `json:"beforeMd5,omitempty"`
	AfterSize  int64  `json:"afterSize"`
	AfterMD5   string `json:"afterMd5,omitempty"`

	LiteralBytes int64 `json:"literalBytes"` // 新文件内容中必须新传的字节
	ReusedBytes  int64 `json:"reusedBytes"`  // 从本地基准拼出的字节
	SigBytes     int64 `json:"sigBytes"`     // 签名(机器人->中心)字节
	SentBytes    int64 `json:"sentBytes"`    // 本轮该文件实际通过链路的总字节

	DurationMs int64 `json:"durationMs"`
	SigMs      int64  `json:"sigMs,omitempty"`   // 机器人算签名耗时
	MatchMs    int64  `json:"matchMs,omitempty"` // 中心算差分耗时
	Retries    int    `json:"retries,omitempty"` // 断网重传次数
	Error      string `json:"error,omitempty"`

	Segs []BlockSeg `json:"segs,omitempty"` // 块分布(块数过多时省略)
}

// RobotReport 一台机器人一轮同步的报告。
type RobotReport struct {
	Robot      string      `json:"robot"`
	BytesSent  int64       `json:"bytesSent"`
	DurationMs int64       `json:"durationMs"`
	Files      []FileEntry `json:"files"`
}

// SyncSummary 一轮同步的汇总(即导出的报告)。
type SyncSummary struct {
	ID         int64         `json:"id"`
	Started    time.Time     `json:"started"`
	Dry        bool          `json:"dry"`
	DurationMs int64         `json:"durationMs"`
	Robots     []RobotReport `json:"robots"`
}

// Stats 内存中的统计存储, 供 Web 查询。
type Stats struct {
	mu      sync.Mutex
	Records []FileEntry    // 仅记录有变化的文件, 供历史查询
	Syncs   []*SyncSummary // 最近若干轮完整报告
}

func NewStats() *Stats { return &Stats{} }

// AddRecord 记录一条有变化的文件记录。
func (s *Stats) AddRecord(syncID int64, robot string, fe FileEntry) {
	fe.SyncID = syncID
	fe.Robot = robot
	s.mu.Lock()
	s.Records = append(s.Records, fe)
	if len(s.Records) > 50000 {
		s.Records = s.Records[len(s.Records)-25000:]
	}
	s.mu.Unlock()
}

// AddSync 记录一轮同步报告。
func (s *Stats) AddSync(sum *SyncSummary) {
	s.mu.Lock()
	s.Syncs = append(s.Syncs, sum)
	if len(s.Syncs) > 100 {
		s.Syncs = s.Syncs[len(s.Syncs)-50:]
	}
	s.mu.Unlock()
}

// LatestSync 最近一轮同步。
func (s *Stats) LatestSync() *SyncSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.Syncs) == 0 {
		return nil
	}
	return s.Syncs[len(s.Syncs)-1]
}

// SyncByID 按 ID 找一轮同步。
func (s *Stats) SyncByID(id int64) *SyncSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.Syncs) - 1; i >= 0; i-- {
		if s.Syncs[i].ID == id {
			return s.Syncs[i]
		}
	}
	return nil
}

// SyncList 列出所有轮次(新的在前)。
func (s *Stats) SyncList() []*SyncSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*SyncSummary, 0, len(s.Syncs))
	for i := len(s.Syncs) - 1; i >= 0; i-- {
		out = append(out, s.Syncs[i])
	}
	return out
}

// History 按机器人+文件路径子串筛选历史记录(新的在前)。
func (s *Stats) History(robot, pathSub string) []FileEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []FileEntry
	for i := len(s.Records) - 1; i >= 0; i-- {
		r := s.Records[i]
		if robot != "" && r.Robot != robot {
			continue
		}
		if pathSub != "" && !contains(r.Path, pathSub) {
			continue
		}
		out = append(out, r)
		if len(out) >= 2000 {
			break
		}
	}
	return out
}

func contains(s, sub string) bool {
	if sub == "" {
		return true
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

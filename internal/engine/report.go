package engine

import (
	"time"

	"tunnel-sync/internal/chunker"
	"tunnel-sync/internal/plan"
)

// Action strings reported per file. They match the vocabulary the web UI and
// the report exporter expect.
const (
	ActionUpToDate = "up-to-date"
	ActionUpdated  = "updated"
	ActionRestored = "restored"
	ActionRemoved  = "removed"
	ActionSkipped  = "skipped"
	ActionFailed   = "failed"
)

// Status strings reported per file.
const (
	StatusOK       = "ok"
	StatusFailed   = "failed"
	StatusSkipped  = "skipped"
	StatusPlanning = "planning"
	StatusSending  = "sending"
)

// ActionPending marks a file that has been listed for the run but not yet
// finished (used only in live status, never in a finished report).
const ActionPending = "pending"

// Segment kinds for the UI bar. A file's segments are sorted and tile
// [0,size) exactly once.
const (
	SegMatch = "match" // bytes copied on the robot from an old local file
	SegNew   = "new"   // bytes sent from the hub
	SegExec  = "exec"  // a robot-side dd command (also a copy from an old file)
	SegSkip  = "skip"  // uncovered (paused or unfinished)
)

// Segment is one contiguous range of the new file with a single provenance, in
// new-file coordinates.
type Segment struct {
	Kind       string `json:"kind"`
	Start      int64  `json:"start"`
	End        int64  `json:"end"`
	SourceOff  int64  `json:"source_off"`
	SourceFile string `json:"source_file,omitempty"`
	Exec       string `json:"exec,omitempty"`
	Bytes      int64  `json:"bytes"`
	Level      int    `json:"level,omitempty"`
}

// Timing breaks a file's wall time into phases, in milliseconds.
type Timing struct {
	PlanMs     float64 `json:"plan_ms"`
	ManifestMs float64 `json:"manifest_ms"`
	TransferMs float64 `json:"transfer_ms"`
	VerifyMs   float64 `json:"verify_ms"`
}

// FileReport is the per-file outcome the UI draws.
type FileReport struct {
	Path        string           `json:"path"`
	Action      string           `json:"action"`
	BeforeSize  int64            `json:"before_size"`
	AfterSize   int64            `json:"after_size"`
	BeforeHash  string           `json:"before_hash"`
	AfterHash   string           `json:"after_hash"`
	Status      string           `json:"status"`
	Err         string           `json:"err,omitempty"`
	BytesSent   int64            `json:"bytes_sent"`
	MetaBytes   int64            `json:"meta_bytes"`
	DataBytes   int64            `json:"data_bytes"`
	ReusedBytes int64            `json:"reused_bytes"`
	NewBytes    int64            `json:"new_bytes"`
	Verbatim    bool             `json:"verbatim"`
	Segments    []Segment        `json:"segments"`
	Timing      Timing           `json:"timing"`
	Retries     int              `json:"retries"`
	PacketsLost int              `json:"packets_lost"`
	Levels      []plan.LevelStat `json:"levels,omitempty"`
	SumHex      string           `json:"sum,omitempty"`
}

// Totals aggregates a run's cost. TransferBytes is the actual radio traffic
// for all changed files; FullBytes is what a whole-file re-send would have
// cost; ReusedBytes is what the robot supplied from local copies.
type Totals struct {
	TransferBytes int64   `json:"transfer_bytes"`
	FullBytes     int64   `json:"full_bytes"`
	ReusedBytes   int64   `json:"reused_bytes"`
	MetaBytes     int64   `json:"meta_bytes"`
	DataBytes     int64   `json:"data_bytes"`
	FilesChanged  int     `json:"files_changed"`
	FilesSame     int     `json:"files_same"`
	FilesFailed   int     `json:"files_failed"`
	FilesRemoved  int     `json:"files_removed"`
	Savings       float64 `json:"savings"` // 1 - Transfer/Full, clamped to [-1,1]
}

// RobotReport is one robot's full run. Under RunAllConverged, Passes is the
// number of sync passes that ran (1 means the hub converged in one pass) and
// SettlePasses holds the FileReports from extra passes made to pick up source
// edits that landed mid-run; Totals include every pass's bytes.
type RobotReport struct {
	Robot        string         `json:"robot"`
	StartedAt    time.Time      `json:"started_at"`
	Finished     time.Time      `json:"finished"`
	Files        []FileReport   `json:"files"`
	Totals       Totals         `json:"totals"`
	Errors       []string       `json:"errors,omitempty"`
	Duration     float64        `json:"duration_ms"`
	Retries      int            `json:"retries"`
	PacketsLost  int            `json:"packets_lost"`
	Passes       int            `json:"passes"`
	SettlePasses [][]FileReport `json:"settle_passes,omitempty"`
}

// DiffReport is one file in compare-only (PlanDiff) mode.
type DiffReport struct {
	Path        string `json:"path"`
	Exists      bool   `json:"exists"`
	Same        bool   `json:"same"`
	DiffBytes   int64  `json:"diff_bytes"`
	TotalSize   int64  `json:"total_size"`
	ReusedBytes int64  `json:"reused_bytes"`
	NewBytes    int64  `json:"new_bytes"`
	BeforeSize  int64  `json:"before_size"`
	SumHex      string `json:"sum,omitempty"`
	Err         string `json:"err,omitempty"`
}

// DiffTotals aggregates a PlanDiff.
type DiffTotals struct {
	Files     int   `json:"files"`
	Same      int   `json:"same"`
	Changed   int   `json:"changed"`
	DiffBytes int64 `json:"diff_bytes"`
	TotalSize int64 `json:"total_size"`
	Reused    int64 `json:"reused_bytes"`
	NewBytes  int64 `json:"new_bytes"`
}

// DiffResult is the compare-only result for a robot.
type DiffResult struct {
	Robot  string       `json:"robot"`
	Files  []DiffReport `json:"files"`
	Totals DiffTotals   `json:"totals"`
	Extras []string     `json:"extras,omitempty"`
	Errors []string     `json:"errors,omitempty"`
}

// RobotLive is the live status snapshot the web layer polls. Files holds the
// latest report per path.
type RobotLive struct {
	Robot     string                `json:"robot"`
	Online    bool                  `json:"online"`
	Down      bool                  `json:"down"`
	UpBps     float64               `json:"up_bps"`
	DownBps   float64               `json:"down_bps"`
	Files     map[string]FileReport `json:"files"`
	Done      bool                  `json:"done"`
	Running   bool                  `json:"running"`
	BytesSent int64                 `json:"bytes_sent"`
	Current   string                `json:"current"`
	Since     time.Time             `json:"since"`
	Error     string                `json:"error,omitempty"`
}

// Options selects the chunk sizes and the plan exchange batch. QuickWeight and
// IDWeight are accepted for source compatibility with older callers but are
// unused: the plan model sends exact content identities, not fingerprints.
type Options struct {
	Spec        chunker.Spec
	UseAuto     bool
	QuickWeight int
	IDWeight    int
	MinSize     int64
	Batch       int
}

// resolveSpec returns the concrete spec for a file of the given size.
func (o Options) resolveSpec(size int64) chunker.Spec {
	if o.UseAuto || o.Spec.Avg <= 0 {
		return chunker.AutoFor(size)
	}
	if o.Spec.Fixed && o.Spec.Avg <= 0 {
		return chunker.AutoFor(size)
	}
	return o.Spec
}

// planOptions converts Options into plan.Options.
func (o Options) planOptions(size int64) plan.Options {
	return plan.Options{Main: o.resolveSpec(size), Batch: o.Batch}
}

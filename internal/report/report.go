// Package report renders the end-of-sync report the operator takes away.
//
// The report is one row per robot per file: what the file looked like before
// the run, what it looks like after, the checksums on both sides, and how much
// of it travelled. CSV is chosen because the depot's ledger is a spreadsheet.
package report

import (
	"encoding/csv"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
)

// FileRow is one robot/file pair in the report.
type FileRow struct {
	Robot       string  `json:"robot"`
	Path        string  `json:"path"`
	Action      string  `json:"action"`
	BeforeSize  int64   `json:"before_size"`
	AfterSize   int64   `json:"after_size"`
	BeforeHash  string  `json:"before_hash"`
	AfterHash   string  `json:"after_hash"`
	BytesSent   int64   `json:"bytes_sent"`
	ReusedBytes int64   `json:"reused_bytes"`
	NewBytes    int64   `json:"new_bytes"`
	FullBytes   int64   `json:"full_bytes"`
	ElapsedMs   float64 `json:"elapsed_ms"`
	Status      string  `json:"status"`
	Error       string  `json:"error"`
	Verified    bool    `json:"verified"`
}

// Report is the whole exportable document.
type Report struct {
	GeneratedAt time.Time `json:"generated_at"`
	RunID       string    `json:"run_id"`
	Rows        []FileRow `json:"rows"`

	TransferBytes int64 `json:"transfer_bytes"`
	FullBytes     int64 `json:"full_bytes"`
	ReusedBytes   int64 `json:"reused_bytes"`
	Files         int   `json:"files"`
	Changed       int   `json:"changed"`
	Failed        int   `json:"failed"`

	// PerRobot is a convenience breakdown for the spreadsheet.
	PerRobot []RobotTotal `json:"per_robot"`
}

// RobotTotal aggregates one robot.
type RobotTotal struct {
	Robot         string `json:"robot"`
	Files         int    `json:"files"`
	TransferBytes int64  `json:"transfer_bytes"`
	FullBytes     int64  `json:"full_bytes"`
	ReusedBytes   int64  `json:"reused_bytes"`
}

// Summarize fills the totals from Rows and sorts them robot, path.
func Summarize(r *Report) {
	r.Rows = append([]FileRow(nil), r.Rows...)
	sort.Slice(r.Rows, func(i, j int) bool {
		if r.Rows[i].Robot != r.Rows[j].Robot {
			return r.Rows[i].Robot < r.Rows[j].Robot
		}
		return r.Rows[i].Path < r.Rows[j].Path
	})
	r.TransferBytes, r.FullBytes, r.ReusedBytes = 0, 0, 0
	r.Files, r.Changed, r.Failed = 0, 0, 0
	robots := map[string]*RobotTotal{}
	for _, row := range r.Rows {
		r.Files++
		r.TransferBytes += row.BytesSent
		r.ReusedBytes += row.ReusedBytes
		if row.Action != "up-to-date" {
			r.Changed++
			r.FullBytes += row.AfterSize
		}
		if row.Status == "failed" || row.Status == "error" {
			r.Failed++
		}
		pr := robots[row.Robot]
		if pr == nil {
			pr = &RobotTotal{Robot: row.Robot}
			robots[row.Robot] = pr
		}
		pr.Files++
		pr.TransferBytes += row.BytesSent
		pr.ReusedBytes += row.ReusedBytes
		if row.Action != "up-to-date" {
			pr.FullBytes += row.AfterSize
		}
	}
	r.PerRobot = r.PerRobot[:0]
	for _, pr := range robots {
		r.PerRobot = append(r.PerRobot, *pr)
	}
	sort.Slice(r.PerRobot, func(i, j int) bool { return r.PerRobot[i].Robot < r.PerRobot[j].Robot })
}

// SavingsPct is how much of a full re-send was avoided, over changed files.
func (r *Report) SavingsPct() float64 {
	if r.FullBytes == 0 {
		return 0
	}
	return 100 * (1 - float64(r.TransferBytes)/float64(r.FullBytes))
}

var columns = []string{
	"robot", "path", "action",
	"size_before", "size_after", "hash_before", "hash_after",
	"bytes_sent", "reused_bytes", "new_bytes", "full_bytes",
	"elapsed_ms", "status", "verified", "error",
}

// WriteCSV renders the report as RFC 4180 CSV. A trailing total row is
// included so a spreadsheet sums correctly without extra formulas.
func WriteCSV(w io.Writer, r *Report) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(columns); err != nil {
		return err
	}
	for _, row := range r.Rows {
		rec := []string{
			row.Robot, row.Path, row.Action,
			strconv.FormatInt(row.BeforeSize, 10),
			strconv.FormatInt(row.AfterSize, 10),
			row.BeforeHash, row.AfterHash,
			strconv.FormatInt(row.BytesSent, 10),
			strconv.FormatInt(row.ReusedBytes, 10),
			strconv.FormatInt(row.NewBytes, 10),
			strconv.FormatInt(row.FullBytes, 10),
			strconv.FormatFloat(row.ElapsedMs, 'f', 1, 64),
			row.Status,
			strconv.FormatBool(row.Verified),
			row.Error,
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	if err := cw.Write([]string{
		"TOTAL", "", "",
		"", "", "", "",
		strconv.FormatInt(r.TransferBytes, 10),
		strconv.FormatInt(r.ReusedBytes, 10),
		"", strconv.FormatInt(r.FullBytes, 10),
		"", fmt.Sprintf("files=%d changed=%d failed=%d", r.Files, r.Changed, r.Failed),
		"", "",
	}); err != nil {
		return err
	}
	cw.Flush()
	return cw.Error()
}

// WriteText renders a human-readable summary followed by the per-file table.
func WriteText(w io.Writer, r *Report) error {
	fmt.Fprintf(w, "sync report %s (run %s)\n", r.GeneratedAt.Format(time.RFC3339), r.RunID)
	fmt.Fprintf(w, "files: %d   changed: %d   failed: %d\n", r.Files, r.Changed, r.Failed)
	fmt.Fprintf(w, "transferred: %d bytes   full re-send would be: %d bytes   reused on the robot: %d bytes (%.1f%% saved)\n\n",
		r.TransferBytes, r.FullBytes, r.ReusedBytes, r.SavingsPct())
	fmt.Fprintf(w, "%-10s %-34s %-10s %12s %12s %10s %8s %s\n",
		"ROBOT", "PATH", "ACTION", "BEFORE", "AFTER", "SENT", "REUSED", "STATUS")
	for _, row := range r.Rows {
		fmt.Fprintf(w, "%-10s %-34s %-10s %12d %12d %10d %8d %s\n",
			row.Robot, shorten(row.Path, 34), row.Action,
			row.BeforeSize, row.AfterSize, row.BytesSent, row.ReusedBytes, row.Status)
	}
	return nil
}

func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	if n < 4 {
		return s[:n]
	}
	return "..." + s[len(s)-n+3:]
}

// Filename is a stable, filesystem-safe name for the export.
func Filename(runID string, at time.Time) string {
	id := strings.ReplaceAll(runID, " ", "_")
	if id == "" {
		id = "run"
	}
	return fmt.Sprintf("sync-report-%s-%s.csv", at.Format("20060102-150405"), id)
}

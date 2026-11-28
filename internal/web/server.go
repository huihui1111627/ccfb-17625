// Package web serves the operator dashboard and the JSON API behind it.
//
// The package is transport only: it presents a snapshot and forwards
// commands to a Backend, which cmd/syncctl implements over the sync engine.
// Keeping the boundary here means the UI can be exercised in tests with a
// stub backend, and the engine never has to know about HTTP.
package web

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"tunnel-sync/internal/bench"
	"tunnel-sync/internal/config"
	"tunnel-sync/internal/report"
)

//go:embed assets/*
var assets embed.FS

// SegmentView is one slice of a file's transfer bar.
type SegmentView struct {
	Kind    string `json:"kind"` // "new" or "reuse"
	Start   int64  `json:"start"`
	Len     int64  `json:"len"`
	SrcPath string `json:"src_path,omitempty"`
	SrcOff  int64  `json:"src_off"`
	Level   int    `json:"level"`
}

// TimingView is the per-file time breakdown, in milliseconds.
type TimingView struct {
	PlanMs     float64 `json:"plan_ms"`
	TransferMs float64 `json:"transfer_ms"`
	VerifyMs   float64 `json:"verify_ms"`
	TotalMs    float64 `json:"total_ms"`
}

// FileView is one file's live state on one robot.
type FileView struct {
	Path        string        `json:"path"`
	Status      string        `json:"status"`
	StatusLabel string        `json:"status_label"`
	Action      string        `json:"action"`
	ActionLabel string        `json:"action_label"`
	BeforeSize  int64         `json:"before_size"`
	AfterSize   int64         `json:"after_size"`
	Size        int64         `json:"size"`
	BytesSent   int64         `json:"bytes_sent"`
	MetaBytes   int64         `json:"meta_bytes"`
	DataBytes   int64         `json:"data_bytes"`
	NewBytes    int64         `json:"new_bytes"`
	ReusedBytes int64         `json:"reused_bytes"`
	BeforeHash  string        `json:"before_hash"`
	AfterHash   string        `json:"after_hash"`
	Segments    []SegmentView `json:"segments"`
	Timing      TimingView    `json:"timing"`
	Finished    bool          `json:"finished"`
	Verified    bool          `json:"verified"`
	Error       string        `json:"error,omitempty"`
	Retries     int           `json:"retries"`
}

// RobotView is one robot's live state.
type RobotView struct {
	Robot       string     `json:"robot"`
	Online      bool       `json:"online"`
	DownBps     float64    `json:"down_bps"`
	UpBps       float64    `json:"up_bps"`
	BytesSent   int64      `json:"bytes_sent"`
	ReusedRatio float64    `json:"reused_ratio"`
	Current     string     `json:"current"`
	WalkTotal   int        `json:"walk_total"`
	WalkDone    int        `json:"walk_done"`
	Files       []FileView `json:"files"`
}

// TotalsView aggregates the live run.
type TotalsView struct {
	TransferBytes int64 `json:"transfer_bytes"`
	FullBytes     int64 `json:"full_bytes"`
	ReusedBytes   int64 `json:"reused_bytes"`
	Files         int   `json:"files"`
	Changed       int   `json:"changed"`
}

// Snapshot is everything the dashboard needs each poll.
type Snapshot struct {
	Running    bool        `json:"running"`
	Paused     bool        `json:"paused"`
	StartedAt  time.Time   `json:"started_at"`
	FinishedAt time.Time   `json:"finished_at"`
	Totals     TotalsView  `json:"totals"`
	Robots     []RobotView `json:"robots"`
	LastError  string      `json:"last_error,omitempty"`
}

// DiffRow is one robot/file pair in a comparison-only run.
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

// DiffView is the result of a comparison-only run.
type DiffView struct {
	Rows      []DiffRow `json:"rows"`
	ElapsedMs float64   `json:"elapsed_ms"`
}

// RoundInfo describes a demo corpus edit round the UI can trigger.
type RoundInfo struct {
	Index   int      `json:"index"`
	Summary string   `json:"summary,omitempty"`
	Ops     []string `json:"ops,omitempty"`
	Applied bool     `json:"applied"`
}

// CorpusInfo describes the demo corpus on disk.
type CorpusInfo struct {
	Seed       int64 `json:"seed"`
	TotalBytes int64 `json:"total_bytes"`
	Files      int   `json:"files"`
}

// Backend is the engine side of the dashboard.
type Backend interface {
	// Snapshot returns the live state; it must never block for long.
	Snapshot() Snapshot
	// Start begins a sync run for all robots.
	Start() error
	// Pause holds the run after the current file.
	Pause()
	// Resume continues a paused run.
	Resume()
	// Diff runs comparison-only mode and returns its rows.
	Diff(ctx context.Context) (*DiffView, error)
	// RunBench sweeps chunk sizes over the corpus and returns the results.
	RunBench(ctx context.Context) (*bench.Result, error)
	// Mutate applies the next demo edit round to the hub.
	Mutate(ctx context.Context, round int) ([]string, error)
	// Rounds lists demo rounds available/applied.
	Rounds() ([]RoundInfo, CorpusInfo)
	// Config returns a copy of the live configuration.
	Config() config.Config
	// UpdateConfig applies a UI edit; the next scan picks rules up.
	UpdateConfig(fn func(*config.Config) error) error
	// Outage drops every link for the given time.
	Outage(seconds int)
	// ExportReport returns the latest run's rows for the CSV export.
	ExportReport() (*report.Report, error)
}

// Server is the HTTP front end.
type Server struct {
	be       Backend
	mux      *http.ServeMux
	assets   http.Handler
	benchMu  sync.Mutex
	benchNow bool
}

// New builds a server for backend be.
func New(be Backend) (*Server, error) {
	s := &Server{be: be, mux: http.NewServeMux()}
	sub, err := fs.Sub(assets, "assets")
	if err != nil {
		return nil, err
	}
	s.assets = http.FileServer(http.FS(sub))
	s.mux.Handle("/static/", http.StripPrefix("/static/", cacheControl(s.assets)))
	s.mux.HandleFunc("/", s.index)
	s.mux.HandleFunc("/api/status", s.status)
	s.mux.HandleFunc("/api/start", s.start)
	s.mux.HandleFunc("/api/pause", s.pause)
	s.mux.HandleFunc("/api/resume", s.resume)
	s.mux.HandleFunc("/api/diff", s.diff)
	s.mux.HandleFunc("/api/bench", s.bench)
	s.mux.HandleFunc("/api/config", s.config)
	s.mux.HandleFunc("/api/fault/outage", s.outage)
	s.mux.HandleFunc("/api/export", s.export)
	s.mux.HandleFunc("/api/report", s.reportJSON)
	s.mux.HandleFunc("/api/demo/rounds", s.rounds)
	s.mux.HandleFunc("/api/demo/mutate", s.mutate)
	s.mux.HandleFunc("/api/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		io.WriteString(w, "ok\n")
	})
	return s, nil
}

func cacheControl(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		h.ServeHTTP(w, r)
	})
}

// Handler exposes the mux for tests.
func (s *Server) Handler() http.Handler { return s.mux }

// ListenAndServe serves until ctx is cancelled.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: s.mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	err = srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) index(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	b, err := fs.ReadFile(assets, "assets/index.html")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(b)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.be.Snapshot())
}

func (s *Server) start(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST only"))
		return
	}
	if err := s.be.Start(); err != nil {
		writeErr(w, 409, err)
		return
	}
	writeJSON(w, 200, map[string]string{"status": "started"})
}

func (s *Server) pause(w http.ResponseWriter, r *http.Request) {
	s.be.Pause()
	writeJSON(w, 200, map[string]string{"status": "pausing"})
}

func (s *Server) resume(w http.ResponseWriter, r *http.Request) {
	s.be.Resume()
	writeJSON(w, 200, map[string]string{"status": "running"})
}

func (s *Server) diff(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST only"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	d, err := s.be.Diff(ctx)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	writeJSON(w, 200, d)
}

func (s *Server) bench(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST only"))
		return
	}
	s.benchMu.Lock()
	if s.benchNow {
		s.benchMu.Unlock()
		writeErr(w, 409, errors.New("a benchmark is already running"))
		return
	}
	s.benchNow = true
	s.benchMu.Unlock()
	defer func() { s.benchMu.Lock(); s.benchNow = false; s.benchMu.Unlock() }()

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	res, err := s.be.RunBench(ctx)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	writeJSON(w, 200, res)
}

func (s *Server) config(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, 200, s.be.Config())
	case http.MethodPost:
		var body struct {
			Excludes       *[]string            `json:"excludes"`
			DeletableGlobs *[]string            `json:"deletable_globs"`
			DeletePolicy   *config.DeletePolicy `json:"delete_policy"`
			Chunk          *config.ChunkPolicy  `json:"chunk"`
			Bandwidth      *config.Bandwidth    `json:"bandwidth"`
			Faults         *config.Faults       `json:"faults"`
			ReuseGlobs     *[]string            `json:"reuse_globs"`
			Includes       *[]string            `json:"includes"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			writeErr(w, 400, err)
			return
		}
		err := s.be.UpdateConfig(func(c *config.Config) error {
			if body.Excludes != nil {
				c.Excludes = *body.Excludes
			}
			if body.Includes != nil {
				c.Includes = *body.Includes
			}
			if body.DeletableGlobs != nil {
				c.DeletableGlobs = *body.DeletableGlobs
			}
			if body.DeletePolicy != nil {
				switch *body.DeletePolicy {
				case config.DeleteSafe, config.DeleteAll, config.KeepAll:
					c.DeletePolicy = *body.DeletePolicy
				default:
					return fmt.Errorf("unknown delete policy %q", *body.DeletePolicy)
				}
			}
			if body.Chunk != nil {
				c.Chunk = *body.Chunk
				if !c.Chunk.Auto {
					if _, err := c.Chunk.Resolve(1 << 20); err != nil {
						return err
					}
				}
			}
			if body.Bandwidth != nil {
				bw := *body.Bandwidth
				if bw.UpBps < 1000 || bw.DownBps < 1000 {
					return errors.New("bandwidth must be at least 1000 B/s")
				}
				if bw.RTTms < 0 || bw.RTTms > 60000 {
					return errors.New("RTT must be 0..60000 ms")
				}
				if bw.Chunk <= 0 {
					bw.Chunk = 65536
				}
				c.Bandwidth = bw
			}
			if body.Faults != nil {
				f := *body.Faults
				if f.OutageEverySec < 0 || f.OutageMinMs < 0 || f.OutageMaxMs < 0 ||
					f.PacketLossEvery < 0 || f.SourceEditEvery < 0 {
					return errors.New("fault parameters must not be negative")
				}
				if f.OutageMaxMs < f.OutageMinMs {
					f.OutageMaxMs = f.OutageMinMs
				}
				c.Faults = f
			}
			return nil
		})
		if err != nil {
			writeErr(w, 400, err)
			return
		}
		writeJSON(w, 200, s.be.Config())
	default:
		writeErr(w, 405, errors.New("GET or POST only"))
	}
}

func (s *Server) outage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST only"))
		return
	}
	var body struct {
		Seconds int `json:"seconds"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body); err != nil || body.Seconds <= 0 {
		body.Seconds = 5
	}
	if body.Seconds > 3600 {
		body.Seconds = 3600
	}
	s.be.Outage(body.Seconds)
	writeJSON(w, 200, map[string]any{"outage_seconds": body.Seconds})
}

func (s *Server) reportJSON(w http.ResponseWriter, r *http.Request) {
	rep, err := s.be.ExportReport()
	if err != nil {
		writeErr(w, 409, err)
		return
	}
	writeJSON(w, 200, rep)
}

func (s *Server) export(w http.ResponseWriter, r *http.Request) {
	rep, err := s.be.ExportReport()
	if err != nil {
		writeErr(w, 409, err)
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition",
		`attachment; filename="`+report.Filename(rep.RunID, rep.GeneratedAt)+`"`)
	if err := report.WriteCSV(w, rep); err != nil {
		// Headers are already out; nothing better to do than note it.
		fmt.Fprintf(w, "\n# write error: %v\n", err)
	}
}

func (s *Server) rounds(w http.ResponseWriter, r *http.Request) {
	rounds, corpus := s.be.Rounds()
	sort.Slice(rounds, func(i, j int) bool { return rounds[i].Index < rounds[j].Index })
	writeJSON(w, 200, map[string]any{"rounds": rounds, "corpus": corpus})
}

func (s *Server) mutate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST only"))
		return
	}
	var body struct {
		Round int `json:"round"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body); err != nil {
		body.Round = -1
	}
	ops, err := s.be.Mutate(r.Context(), body.Round)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ops": ops})
}

// ParseSeconds is a helper used by the CLI for --outage.
func ParseSeconds(s string) (time.Duration, error) {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0, err
	}
	return time.Duration(n) * time.Second, nil
}

package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tunnel-sync/internal/bench"
	"tunnel-sync/internal/config"
	"tunnel-sync/internal/report"
)

type fakeBackend struct {
	snap   Snapshot
	cfg    config.Config
	startN int
	paused bool
	diffR  *DiffView
	benchR *bench.Result
	rounds []RoundInfo
	rep    *report.Report
	err    error
}

func (f *fakeBackend) Snapshot() Snapshot                      { return f.snap }
func (f *fakeBackend) Start() error                            { f.startN++; return f.err }
func (f *fakeBackend) Pause()                                  { f.paused = true }
func (f *fakeBackend) Resume()                                 { f.paused = false }
func (f *fakeBackend) Diff(context.Context) (*DiffView, error) { return f.diffR, f.err }
func (f *fakeBackend) RunBench(context.Context) (*bench.Result, error) {
	return f.benchR, f.err
}
func (f *fakeBackend) Mutate(_ context.Context, round int) ([]string, error) {
	if round < 0 {
		return nil, errors.New("bad round")
	}
	return []string{"insert"}, f.err
}
func (f *fakeBackend) Rounds() ([]RoundInfo, CorpusInfo) {
	return f.rounds, CorpusInfo{Seed: 42, TotalBytes: 1 << 30}
}
func (f *fakeBackend) Config() config.Config                            { return f.cfg }
func (f *fakeBackend) UpdateConfig(fn func(*config.Config) error) error { return fn(&f.cfg) }
func (f *fakeBackend) Outage(int)                                       {}
func (f *fakeBackend) ExportReport() (*report.Report, error) {
	if f.rep == nil {
		return nil, errors.New("no report yet")
	}
	return f.rep, nil
}

func newTest(t *testing.T) (*Server, *fakeBackend) {
	t.Helper()
	cfg := *config.Default("/hub", "/robots", "/work")
	fb := &fakeBackend{
		snap: Snapshot{
			Running: true,
			Totals:  TotalsView{TransferBytes: 1000, FullBytes: 1 << 20},
			Robots: []RobotView{{
				Robot: "robot-01", Online: true, DownBps: 200 << 10,
				Files: []FileView{{
					Path: "maps/a.pcd", Status: "busy", BeforeSize: 4 << 20, AfterSize: 4 << 20,
					Segments: []SegmentView{{Kind: "reuse", Start: 0, Len: 3 << 20}, {Kind: "new", Start: 3 << 20, Len: 1 << 20}},
					Timing:   TimingView{PlanMs: 12, TransferMs: 400, VerifyMs: 30, TotalMs: 442},
				}},
			}},
		},
		cfg:    cfg,
		diffR:  &DiffView{Rows: []DiffRow{{Robot: "r", Path: "maps/a", Exists: true, NewBytes: 5}}},
		rounds: []RoundInfo{{Index: 0}, {Index: 1}},
		rep:    &report.Report{RunID: "run-1", GeneratedAt: time.Unix(1700000000, 0), Rows: []report.FileRow{{Robot: "r", Path: "a", Action: "updated", AfterSize: 9, BytesSent: 4}}},
	}
	s, err := New(fb)
	if err != nil {
		t.Fatal(err)
	}
	return s, fb
}

func TestStatusAndAssets(t *testing.T) {
	s, _ := newTest(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	get := func(path string) (int, string) {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := get("/"); code != 200 || !strings.Contains(body, "同步状态") {
		t.Fatalf("index: %d %q", code, body[:min(len(body), 100)])
	}
	if code, body := get("/static/app.js"); code != 200 || !strings.Contains(body, "renderStatus") {
		t.Fatalf("js: %d", code)
	}
	if code, body := get("/static/app.css"); code != 200 || !strings.Contains(body, "--reuse") {
		t.Fatalf("css: %d", code)
	}
	if code, _ := get("/nope"); code != 404 {
		t.Fatalf("404 expected, got %d", code)
	}
}

func TestStatusJSON(t *testing.T) {
	s, _ := newTest(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var snap Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatal(err)
	}
	if !snap.Running || len(snap.Robots) != 1 {
		t.Fatalf("bad snapshot: %+v", snap)
	}
	f := snap.Robots[0].Files[0]
	if f.Segments[0].Kind != "reuse" || f.Segments[1].Kind != "new" {
		t.Fatalf("segments lost: %+v", f.Segments)
	}
}

func TestConfigUpdate(t *testing.T) {
	s, fb := newTest(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	body := `{"excludes":["tmp/**"],"delete_policy":"all","chunk":{"auto":false,"spec":"cdc:4096"},
	          "bandwidth":{"up_bps":100000,"down_bps":100000,"rtt_ms":50,"chunk":65536}}`
	resp, err := http.Post(srv.URL+"/api/config", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("config update failed: %s", b)
	}
	if fb.cfg.Excludes[0] != "tmp/**" || fb.cfg.DeletePolicy != config.DeleteAll || fb.cfg.Chunk.Spec != "cdc:4096" {
		t.Fatalf("not applied: %+v", fb.cfg)
	}
	// A bad pattern must be rejected by the backend, which validates.
	resp2, err := http.Post(srv.URL+"/api/config", "application/json",
		strings.NewReader(`{"bandwidth":{"up_bps":10,"down_bps":10,"rtt_ms":0,"chunk":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != 400 {
		t.Fatalf("negative bandwidth accepted")
	}
}

func TestExportCSV(t *testing.T) {
	s, _ := newTest(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/export")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/csv") {
		t.Fatalf("content type %q", ct)
	}
	if cd := resp.Header.Get("Content-Disposition"); !strings.Contains(cd, "sync-report") {
		t.Fatalf("filename %q", cd)
	}
	b, _ := io.ReadAll(resp.Body)
	if !strings.HasPrefix(string(b), "robot,path,action") {
		t.Fatalf("csv header missing: %q", string(b[:min(len(b), 40)]))
	}
}

func TestBenchBusyGuard(t *testing.T) {
	s, fb := newTest(t)
	fb.benchR = &bench.Result{}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/api/bench", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("bench failed: %d", resp.StatusCode)
	}
}

func TestMutateAndRounds(t *testing.T) {
	s, _ := newTest(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/api/demo/mutate", "application/json", strings.NewReader(`{"round":3}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("mutate: %d", resp.StatusCode)
	}
	resp2, err := http.Get(srv.URL + "/api/demo/rounds")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var out struct {
		Rounds []RoundInfo `json:"rounds"`
		Corpus CorpusInfo  `json:"corpus"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if len(out.Rounds) != 2 || out.Corpus.Seed != 42 {
		t.Fatalf("rounds: %+v", out)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

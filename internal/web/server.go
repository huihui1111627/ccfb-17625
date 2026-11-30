// Package web 提供同步监控网页和 JSON API。
package web

import (
	"context"
	_ "embed"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	"pipesync/internal/core"
)

//go:embed ui.html
var uiHTML []byte

// Server 监控网页服务。
type Server struct {
	Mgr *core.Manager
	// MutateFunc 演示用: 模拟一次源文件修改, 可为 nil。
	MutateFunc func() error
}

// Handler 返回 HTTP 处理器。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/api/overview", s.handleOverview)
	mux.HandleFunc("/api/files", s.handleFiles)
	mux.HandleFunc("/api/history", s.handleHistory)
	mux.HandleFunc("/api/sync", s.handleSync)
	mux.HandleFunc("/api/syncs", s.handleSyncs)
	mux.HandleFunc("/api/report", s.handleReport)
	mux.HandleFunc("/api/config", s.handleConfig)
	mux.HandleFunc("/api/centerfiles", s.handleCenterFiles)
	mux.HandleFunc("/api/chunkbench", s.handleChunkBench)
	mux.HandleFunc("/api/mutate", s.handleMutate)
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(uiHTML)
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.Mgr.Overview())
}

func (s *Server) handleFiles(w http.ResponseWriter, r *http.Request) {
	robot := r.URL.Query().Get("robot")
	sum := s.Mgr.Stats.LatestSync()
	if sum == nil {
		writeJSON(w, map[string]any{"files": []any{}})
		return
	}
	for _, rr := range sum.Robots {
		if rr.Robot == robot || robot == "" {
			writeJSON(w, map[string]any{
				"syncId": sum.ID, "dry": sum.Dry, "robot": rr.Robot,
				"bytesSent": rr.BytesSent, "durationMs": rr.DurationMs,
				"files": rr.Files,
			})
			return
		}
	}
	writeJSON(w, map[string]any{"files": []any{}})
}

func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	writeJSON(w, s.Mgr.Stats.History(q.Get("robot"), q.Get("path")))
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, fmt.Errorf("POST only"))
		return
	}
	if s.Mgr.Running() {
		writeErr(w, http.StatusConflict, core.ErrBusy)
		return
	}
	dry := r.URL.Query().Get("dry") == "1" || r.URL.Query().Get("dry") == "true"
	go s.Mgr.RunPass(context.Background(), dry) // 不能用请求的 ctx: 响应返回后它会被取消
	writeJSON(w, map[string]any{"started": true, "dry": dry})
}

func (s *Server) handleSyncs(w http.ResponseWriter, r *http.Request) {
	type item struct {
		ID         int64  `json:"id"`
		Started    string `json:"started"`
		Dry        bool   `json:"dry"`
		DurationMs int64  `json:"durationMs"`
	}
	var out []item
	for _, sum := range s.Mgr.Stats.SyncList() {
		out = append(out, item{sum.ID, sum.Started.Format("01-02 15:04:05"), sum.Dry, sum.DurationMs})
	}
	writeJSON(w, out)
}

func (s *Server) handleReport(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var sum *core.SyncSummary
	if idStr := q.Get("sync"); idStr != "" {
		id, _ := strconv.ParseInt(idStr, 10, 64)
		sum = s.Mgr.Stats.SyncByID(id)
	} else {
		sum = s.Mgr.Stats.LatestSync()
	}
	if sum == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("还没有同步记录"))
		return
	}
	if q.Get("fmt") == "csv" {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=sync-report-%d.csv", sum.ID))
		cw := csv.NewWriter(w)
		cw.Write([]string{"robot", "file", "action", "before_size", "before_md5", "after_size", "after_md5", "literal_bytes", "reused_bytes", "sent_bytes", "duration_ms"})
		for _, rr := range sum.Robots {
			for _, f := range rr.Files {
				cw.Write([]string{
					rr.Robot, f.Path, f.Action,
					strconv.FormatInt(f.BeforeSize, 10), f.BeforeMD5,
					strconv.FormatInt(f.AfterSize, 10), f.AfterMD5,
					strconv.FormatInt(f.LiteralBytes, 10),
					strconv.FormatInt(f.ReusedBytes, 10),
					strconv.FormatInt(f.SentBytes, 10),
					strconv.FormatInt(f.DurationMs, 10),
				})
			}
		}
		cw.Flush()
		return
	}
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=sync-report-%d.json", sum.ID))
	writeJSON(w, sum)
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, s.Mgr.Config())
	case http.MethodPost:
		var c core.Config
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := s.Mgr.UpdateConfig(&c); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, map[string]any{"ok": true, "note": "已保存, 下一轮同步生效"})
	default:
		writeErr(w, http.StatusMethodNotAllowed, fmt.Errorf("GET/POST only"))
	}
}

func (s *Server) handleCenterFiles(w http.ResponseWriter, r *http.Request) {
	files, err := s.Mgr.CenterFiles()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, files)
}

func (s *Server) handleChunkBench(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Query().Get("path")
	if p == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("缺少 path 参数"))
		return
	}
	sizes := []int{4096, 16384, 65536, 262144, 1048576}
	res, err := s.Mgr.ChunkBench(p, sizes)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, res)
}

func (s *Server) handleMutate(w http.ResponseWriter, r *http.Request) {
	if s.MutateFunc == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("未启用"))
		return
	}
	if err := s.MutateFunc(); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, map[string]any{"ok": true})
}

package engine

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"tunnel-sync/internal/simnet"
)

// SourceFile is one hub file visible to a scan.
type SourceFile struct {
	Path    string    `json:"path"`
	Size    int64     `json:"size"`
	ModTime time.Time `json:"mod_time"`
}

// peerFunc handles a request message in process and returns the reply message.
// The hub meters the wire exchange around the call; the function itself does
// local disk work only.
type peerFunc func(*Message) (*Message, error)

// Hub is the source of truth side of the sync. It owns the hub inventory, the
// per-robot links, and the last report for each robot.
//
// Hub methods are safe for concurrent use. The UI reads snapshots while Sync
// runs for several robots; a robot's run is serialised by its link object and
// the per-robot pending state.
type Hub struct {
	cfg  Config
	excl *globSet

	links map[string]*simnet.Link

	mu        sync.RWMutex
	peers     map[string]peerFunc
	reports   map[string]*RobotReport
	live      map[string]*RobotLive
	clientInv map[string]*Inventory
	verbose   bool
	reqCounts map[string]int
	errs      errList
	locks     *runLocks
	pend      *pendingStore
	hashCache *hashCache

	paused     bool
	pauseCh    chan struct{}
	faults     *FaultSpec
	faultOnce  sync.Once
	sourceEdit SourceEdit

	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewHub builds a hub over cfg.Root. links maps robot name to its simulated
// radio; a robot with no link can still be planned/compared but not synced.
func NewHub(cfg Config, links map[string]*simnet.Link) (*Hub, error) {
	if err := applyConfigDefaults(&cfg); err != nil {
		return nil, err
	}
	excl, err := newGlobSet(cfg.Excludes)
	if err != nil {
		return nil, fmt.Errorf("engine: hub excludes: %w", err)
	}
	if _, err := os.Stat(cfg.Root); err != nil {
		return nil, fmt.Errorf("engine: hub root: %w", err)
	}
	if links == nil {
		links = map[string]*simnet.Link{}
	}
	h := &Hub{
		cfg:       cfg,
		excl:      excl,
		links:     links,
		peers:     map[string]peerFunc{},
		reports:   map[string]*RobotReport{},
		live:      map[string]*RobotLive{},
		clientInv: map[string]*Inventory{},
		reqCounts: map[string]int{},
		locks:     newRunLocks(),
		stopCh:    make(chan struct{}),
	}
	ps, err := newPendingStore(cfg.PendingPath)
	if err != nil {
		return nil, fmt.Errorf("engine: pending state: %w", err)
	}
	h.pend = ps
	h.hashCache = newHashCache(hubIndexPath(cfg.WorkDir))
	return h, nil
}

// Config returns the effective hub configuration.
func (h *Hub) Config() Config { return h.cfg }

// Root is the hub source directory.
func (h *Hub) Root() string { return h.cfg.Root }

// WorkDir is the hub scratch directory.
func (h *Hub) WorkDir() string { return h.cfg.WorkDir }

// Link returns a robot's radio link, or nil.
func (h *Hub) Link(robot string) *simnet.Link {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.links[robot]
}

// SetLink installs or replaces a robot's radio link.
func (h *Hub) SetLink(robot string, l *simnet.Link) {
	h.mu.Lock()
	h.links[robot] = l
	spec := h.faults
	h.mu.Unlock()
	if spec != nil {
		applyLinkFaults(l, *spec)
	}
}

// Robots lists the robot names the hub knows about (links plus peers).
func (h *Hub) Robots() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	seen := map[string]bool{}
	for n := range h.links {
		seen[n] = true
	}
	for n := range h.peers {
		seen[n] = true
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	return out
}

// RegisterPeer binds an in-process robot handler. It is how the hub reaches a
// Client without a network stack: every request is encoded, metered on the
// link, and decoded, so the wire cost is real even though both ends share an
// address space.
func (h *Hub) RegisterPeer(robot string, fn func(*Message) (*Message, error)) {
	h.mu.Lock()
	h.peers[robot] = peerFunc(fn)
	if h.live == nil {
		h.live = map[string]*RobotLive{}
	}
	if _, ok := h.live[robot]; !ok {
		h.live[robot] = &RobotLive{Robot: robot, Files: map[string]FileReport{}}
	}
	h.mu.Unlock()
}

// UnregisterPeer removes a robot handler.
func (h *Hub) UnregisterPeer(robot string) {
	h.mu.Lock()
	delete(h.peers, robot)
	h.mu.Unlock()
}

func (h *Hub) peer(robot string) (peerFunc, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	p, ok := h.peers[robot]
	return p, ok
}

// Close stops background work. It is idempotent.
func (h *Hub) Close() error {
	h.stopOnce.Do(func() { close(h.stopCh) })
	return nil
}

// SetVerbose makes the hub record a counter per request type.
func (h *Hub) SetVerbose(v bool) {
	h.mu.Lock()
	h.verbose = v
	h.mu.Unlock()
}

// Verbose reports the verbose flag.
func (h *Hub) Verbose() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.verbose
}

// RequestCounts returns how many requests of each kind the hub has issued.
func (h *Hub) RequestCounts() map[string]int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make(map[string]int, len(h.reqCounts))
	for k, v := range h.reqCounts {
		out[k] = v
	}
	return out
}

func (h *Hub) noteRequest(kind string) {
	h.mu.Lock()
	h.reqCounts[kind]++
	h.mu.Unlock()
}

// SetClientInventory records the inventory most recently received from a
// robot, for tests and the UI.
func (h *Hub) SetClientInventory(robot string, inv *Inventory) {
	h.mu.Lock()
	h.clientInv[robot] = inv
	h.mu.Unlock()
}

// ClientInventory returns the inventory last received from the robot.
func (h *Hub) ClientInventory(robot string) *Inventory {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.clientInv[robot]
}

// Scan walks the hub root, honoring excludes and skipping the tool's own work
// directories.
func (h *Hub) Scan() ([]SourceFile, error) {
	root := h.cfg.Root
	var out []SourceFile
	werr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			// A vanished file mid-walk is not fatal; report others.
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if p == root {
			return nil
		}
		rel, rerr := relSlash(root, p)
		if rerr != nil {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if isScratchDir(p, h.cfg.WorkDir) || isScratchName(d.Name()) {
				return filepath.SkipDir
			}
			if h.excl.Match(rel) || h.excl.Match(rel+"/") {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if isScratchName(d.Name()) || excludedFile(d.Name()) {
			return nil
		}
		if h.excl.Match(rel) {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		out = append(out, SourceFile{Path: rel, Size: info.Size(), ModTime: info.ModTime()})
		return nil
	})
	if werr != nil {
		return nil, fmt.Errorf("engine: scan %s: %w", root, werr)
	}
	return out, nil
}

// hubPath maps a relative path to an absolute hub path.
func (h *Hub) hubPath(rel string) string { return joinRel(h.cfg.Root, rel) }

// openHubFile opens a hub file for random access. The caller closes it.
func (h *Hub) openHubFile(rel string) (*os.File, error) {
	clean, err := cleanRel(rel)
	if err != nil {
		return nil, err
	}
	return os.Open(joinRel(h.cfg.Root, clean))
}

// withContextSleep sleeps for d or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// callRetrier performs one request/reply exchange through fn with the retry
// policy: a lost packet backs off 50ms, doubling, up to cfg.Retries; a link
// outage polls until it heals or ctx ends. It counts retries and packets lost
// through the supplied counters.
//
// Retries persist across a whole file and across the run, so a long outage on
// a big file does not exhaust the attempt budget before the link returns; a
// single file that is genuinely lossy still cannot loop forever because the
// loss count is checked against cfg.Retries.
func (h *Hub) callRetrier(ctx context.Context, link *simnet.Link, fn func() error, retries, lost *int) error {
	backoff := 50 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn()
		switch {
		case err == nil:
			return nil
		case errors.Is(err, simnet.ErrPacket):
			*lost++
			*retries++
			if *lost > max(h.cfg.Retries+1, 64) {
				return fmt.Errorf("%w: %d losses", ErrPacketLoss, *lost)
			}
			if serr := sleepCtx(ctx, backoff); serr != nil {
				return serr
			}
			backoff *= 2
			if backoff > 2*time.Second {
				backoff = 2 * time.Second
			}
		case errors.Is(err, simnet.ErrDown):
			// An outage is not a lost packet: wait it out and continue from
			// where we are, without restarting the file.
			*retries++
			if serr := waitLinkUp(ctx, link); serr != nil {
				return serr
			}
			backoff = 50 * time.Millisecond
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return err
		default:
			return err
		}
	}
}

// waitLinkUp blocks until the link reports usable or ctx ends.
func waitLinkUp(ctx context.Context, link *simnet.Link) error {
	if link == nil {
		return ErrNoLink
	}
	for link.Down() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

// exchange performs one metered request and returns the decoded reply. req and
// resp are the exact encoded lengths; the link charges them. The returned
// waste is bytes charged twice by a lost message.
func exchange(ctx context.Context, link *simnet.Link, req, resp []byte, cands []string) (*Message, int64, error) {
	if link == nil {
		return nil, 0, ErrNoLink
	}
	waste, err := link.Push(ctx, int64(len(req)), int64(len(resp)))
	if err != nil {
		return nil, waste, err
	}
	rep, derr := decodeMessage(resp, cands)
	if derr != nil {
		return nil, waste, derr
	}
	return rep, waste, nil
}

// pushCall encodes req, invokes the in-process peer, and meters the exchange.
// A peer error is returned unmetered (it never produced a reply); a peer
// reply carrying .Error is a protocol-level failure reported to the caller.
//
// The returned n is the exact number of bytes the link charged during the
// exchange, both directions and including any retransmission waste, measured
// from the link's own counters. That keeps report totals equal to the radio
// meter even when a message is lost and replayed.
func (h *Hub) pushCall(ctx context.Context, link *simnet.Link, peer peerFunc, robot string, req *Message, cands []string, retries, lost *int) (*Message, int64, error) {
	reqBytes, err := encodeMessage(req, cands)
	if err != nil {
		return nil, 0, err
	}
	h.noteRequest(req.Kind)
	startUp, startDown := linkCounters(link)
	var (
		reply *Message
	)
	err = h.callRetrier(ctx, link, func() error {
		// The peer runs locally, so the same request may be replayed after a
		// lost message; handlers are written to be idempotent.
		m, perr := peer(req)
		if perr != nil {
			return perr
		}
		if m == nil {
			m = &Message{Kind: req.Kind}
		}
		enc, eerr := encodeMessage(m, cands)
		if eerr != nil {
			return eerr
		}
		reply = m
		// Meter the actual exchange. Push returns ErrPacket after charging
		// the bytes, which is exactly what the retry loop must observe.
		_, werr := link.Push(ctx, int64(len(reqBytes)), int64(len(enc)))
		return werr
	}, retries, lost)
	charged := linkCharged(link, startUp, startDown)
	if err != nil {
		return nil, charged, err
	}
	return reply, charged, nil
}

// linkCounters snapshots the link's up/down byte counters.
func linkCounters(l *simnet.Link) (up, down int64) {
	if l == nil {
		return 0, 0
	}
	st := l.Stats()
	return st.Up, st.Down
}

// linkCharged returns the bytes charged since the snapshot, in both
// directions.
func linkCharged(l *simnet.Link, up0, down0 int64) int64 {
	if l == nil {
		return 0
	}
	st := l.Stats()
	return (st.Up - up0) + (st.Down - down0)
}

// RobotReports returns a snapshot of the last run report per robot, keyed by
// robot name.
func (h *Hub) RobotReports() []RobotReport {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]RobotReport, 0, len(h.reports))
	for _, r := range h.reports {
		out = append(out, *r)
	}
	return out
}

// RobotReport returns the last report for one robot.
func (h *Hub) RobotReport(robot string) (*RobotReport, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	r, ok := h.reports[robot]
	if !ok {
		return nil, false
	}
	cp := *r
	return &cp, true
}

// RobotStatus returns live per-robot status for the UI.
func (h *Hub) RobotStatus() map[string]RobotLive {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make(map[string]RobotLive, len(h.live))
	for name, lv := range h.live {
		cp := *lv
		cp.Files = make(map[string]FileReport, len(lv.Files))
		for k, v := range lv.Files {
			cp.Files[k] = v
		}
		if link, ok := h.links[name]; ok {
			st := link.Stats()
			cp.Online = !st.Due
			cp.Down = st.Due
			cp.UpBps = st.UpBps
			cp.DownBps = st.DownBps
			cp.BytesSent = st.Down
		}
		out[name] = cp
	}
	for name, link := range h.links {
		if _, ok := out[name]; ok {
			continue
		}
		st := link.Stats()
		out[name] = RobotLive{
			Robot:     name,
			Online:    !st.Due,
			Down:      st.Due,
			UpBps:     st.UpBps,
			DownBps:   st.DownBps,
			BytesSent: st.Down,
			Files:     map[string]FileReport{},
		}
	}
	return out
}

// setLive applies fn to a robot's live entry.
func (h *Hub) setLive(robot string, fn func(*RobotLive)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	lv := h.live[robot]
	if lv == nil {
		lv = &RobotLive{Robot: robot, Files: map[string]FileReport{}}
		h.live[robot] = lv
	}
	fn(lv)
}

// storeReport records a finished run for a robot.
func (h *Hub) storeReport(rep *RobotReport) {
	h.mu.Lock()
	h.reports[rep.Robot] = rep
	lv := h.live[rep.Robot]
	if lv == nil {
		lv = &RobotLive{Robot: rep.Robot, Files: map[string]FileReport{}}
		h.live[rep.Robot] = lv
	}
	lv.Running = false
	lv.Done = true
	lv.Error = ""
	for _, f := range rep.Files {
		lv.Files[f.Path] = f
	}
	h.mu.Unlock()
}

// Errors returns accumulated non-fatal errors seen during runs.
func (h *Hub) Errors() []string { return h.errs.Snapshot() }

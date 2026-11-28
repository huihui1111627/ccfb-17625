package engine

import (
	"context"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"tunnel-sync/internal/simnet"
)

// Pause stops in-progress runs at the next file boundary. Transfers already
// staged stay staged and resume on the next run; a run that observes the pause
// marks its remaining files "skipped" (ActionSkipped). A paused hub also makes
// a run wait at every file boundary until Resume, so a run started while
// paused makes no progress.
func (h *Hub) Pause() {
	h.mu.Lock()
	h.paused = true
	h.pauseCh = make(chan struct{})
	h.mu.Unlock()
}

// Paused reports whether runs are paused.
func (h *Hub) Paused() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.paused
}

// Resume lets paused runs continue.
func (h *Hub) Resume() {
	h.mu.Lock()
	h.paused = false
	if h.pauseCh != nil {
		close(h.pauseCh)
		h.pauseCh = nil
	}
	h.mu.Unlock()
}

// RunAll runs Sync for each robot concurrently and returns the per-robot
// reports keyed by robot. Robots that fail get a report plus the error text in
// Errors; the map always has an entry for every requested robot. Pause is
// honored between files.
func (h *Hub) RunAll(ctx context.Context, robots []string) map[string]*RobotReport {
	if len(robots) == 0 {
		robots = h.Robots()
		sort.Strings(robots)
	}
	out := make(map[string]*RobotReport, len(robots))
	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for _, robot := range robots {
		robot := robot
		wg.Add(1)
		go func() {
			defer wg.Done()
			rep, err := h.Sync(ctx, robot)
			if rep == nil {
				rep = &RobotReport{Robot: robot, StartedAt: time.Now(), Finished: time.Now()}
			}
			if err != nil {
				rep.Errors = append(rep.Errors, err.Error())
			}
			mu.Lock()
			out[robot] = rep
			mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

// LatestReports returns the last completed report per robot.
func (h *Hub) LatestReports() map[string]*RobotReport {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make(map[string]*RobotReport, len(h.reports))
	for k, v := range h.reports {
		cp := *v
		out[k] = &cp
	}
	return out
}

// RunAllConverged runs RunAll, then re-checks each robot with the cheap
// PlanDiffFast and runs another pass when a hub file still differs. This makes
// "after the sync every directory is byte-identical" true even when a hub file
// is edited while a robot is downloading an earlier version: the first pass may
// land a stale copy (or fail a commit), and the next pass picks up the current
// bytes. maxPasses bounds the work (default 3). Totals accumulate every pass's
// bytes; a robot's Files/SettlePasses carry each pass's per-file reports.
func (h *Hub) RunAllConverged(ctx context.Context, robots []string, maxPasses int) map[string]*RobotReport {
	if maxPasses <= 0 {
		maxPasses = 3
	}
	if len(robots) == 0 {
		robots = h.Robots()
		sort.Strings(robots)
	}
	started := time.Now()
	final := make(map[string]*RobotReport, len(robots))
	for _, r := range robots {
		final[r] = &RobotReport{Robot: r, StartedAt: started}
	}

	for pass := 1; pass <= maxPasses; pass++ {
		if err := ctx.Err(); err != nil {
			break
		}
		reports := h.RunAll(ctx, robots)
		for _, r := range robots {
			rep := reports[r]
			if rep == nil {
				continue
			}
			agg := final[r]
			if pass == 1 {
				agg.Files = rep.Files
				agg.Errors = append(agg.Errors, rep.Errors...)
				agg.Retries += rep.Retries
				agg.PacketsLost += rep.PacketsLost
			} else {
				agg.SettlePasses = append(agg.SettlePasses, rep.Files)
				for _, f := range rep.Files {
					if f.Action == ActionUpdated || f.Action == ActionRestored || f.Action == ActionFailed {
						agg.Errors = appendIfNew(agg.Errors, f.Err)
					}
				}
				agg.Retries += rep.Retries
				agg.PacketsLost += rep.PacketsLost
			}
			agg.Totals = addTotals(agg.Totals, rep.Totals)
			agg.Passes = pass
		}
		// Converged when no robot reports a pending difference.
		dirty := false
		for _, r := range robots {
			if ctx.Err() != nil {
				break
			}
			diff, err := h.PlanDiffFast(ctx, r)
			if err != nil {
				// Cannot check (link down, no peer): stop rather than loop.
				continue
			}
			if diffDirty(diff) {
				dirty = true
			}
		}
		if !dirty {
			break
		}
	}

	for _, r := range robots {
		agg := final[r]
		agg.Finished = time.Now()
		agg.Duration = float64(agg.Finished.Sub(agg.StartedAt)) / float64(time.Millisecond)
		h.storeReport(agg)
	}
	return final
}

// diffDirty reports whether a fast diff found any file still needing bytes.
func diffDirty(d *DiffResult) bool {
	if d == nil {
		return false
	}
	for _, f := range d.Files {
		if !f.Same && (f.NewBytes > 0 || f.DiffBytes > 0 || f.Err != "") {
			return true
		}
	}
	return false
}

// addTotals folds b into a.
func addTotals(a, b Totals) Totals {
	a.TransferBytes += b.TransferBytes
	a.FullBytes += b.FullBytes
	a.ReusedBytes += b.ReusedBytes
	a.MetaBytes += b.MetaBytes
	a.DataBytes += b.DataBytes
	a.FilesChanged += b.FilesChanged
	a.FilesSame += b.FilesSame
	a.FilesFailed += b.FilesFailed
	a.FilesRemoved += b.FilesRemoved
	if a.FullBytes > 0 {
		a.Savings = 1 - float64(a.TransferBytes)/float64(a.FullBytes)
	}
	return a
}

// appendIfNew appends s when non-empty and not already present.
func appendIfNew(list []string, s string) []string {
	if s == "" {
		return list
	}
	for _, v := range list {
		if v == s {
			return list
		}
	}
	return append(list, s)
}

// RunTotals sums the latest reports across robots.
func (h *Hub) RunTotals() Totals {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var t Totals
	for _, r := range h.reports {
		t.TransferBytes += r.Totals.TransferBytes
		t.FullBytes += r.Totals.FullBytes
		t.ReusedBytes += r.Totals.ReusedBytes
		t.MetaBytes += r.Totals.MetaBytes
		t.DataBytes += r.Totals.DataBytes
		t.FilesChanged += r.Totals.FilesChanged
		t.FilesSame += r.Totals.FilesSame
		t.FilesFailed += r.Totals.FilesFailed
		t.FilesRemoved += r.Totals.FilesRemoved
	}
	if t.FullBytes > 0 {
		t.Savings = 1 - float64(t.TransferBytes)/float64(t.FullBytes)
	}
	return t
}

// FaultSpec drives the self-test fault injection across all robots.
type FaultSpec struct {
	// Enabled turns the schedule on.
	Enabled bool
	// OutageEvery sec is the mean interval between outages; 0 disables them.
	OutageEvery time.Duration
	// OutageMin/OutageMax bound each outage.
	OutageMin time.Duration
	OutageMax time.Duration
	// PacketLossEvery drops one message after every N messages; 0 disables.
	PacketLossEvery int
	// SourceEditEvery, when set, asks the hub to mutate the source tree on
	// that cadence (the caller supplies the edit through SourceEdit).
	SourceEditEvery time.Duration
	// Seed seeds the fault scheduler.
	Seed uint64
}

// SetFaults applies a fault schedule to every currently registered robot link.
// The hub keeps the spec and applies it to links added later through SetLink.
// It is safe to call while runs are in flight.
func (h *Hub) SetFaults(spec FaultSpec) {
	h.mu.Lock()
	h.faults = &spec
	links := make(map[string]*simnet.Link, len(h.links))
	for k, v := range h.links {
		links[k] = v
	}
	h.mu.Unlock()
	for _, l := range links {
		applyLinkFaults(l, spec)
	}
	if spec.Enabled && spec.OutageEvery > 0 {
		h.startOutageLoop()
	}
}

// applyLinkFaults installs the packet-loss knob on one link.
func applyLinkFaults(l *simnet.Link, spec FaultSpec) {
	if l == nil {
		return
	}
	if spec.Enabled && spec.PacketLossEvery > 0 {
		l.LostAfter(spec.PacketLossEvery)
	} else {
		l.LostAfter(0)
	}
}

// startOutageLoop starts a background outage scheduler once.
func (h *Hub) startOutageLoop() {
	h.faultOnce.Do(func() {
		go func() {
			rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0x5eed))
			for {
				h.mu.RLock()
				spec := h.faults
				h.mu.RUnlock()
				if spec == nil || !spec.Enabled || spec.OutageEvery <= 0 {
					return
				}
				// Jitter around the requested interval.
				next := spec.OutageEvery/2 + time.Duration(rng.Int64N(int64(spec.OutageEvery)))
				select {
				case <-h.stopCh:
					return
				case <-time.After(next):
				}
				d := spec.OutageMin
				if spec.OutageMax > spec.OutageMin {
					d += time.Duration(rng.Int64N(int64(spec.OutageMax - spec.OutageMin)))
				}
				h.mu.RLock()
				for _, l := range h.links {
					l.Outage(d)
				}
				h.mu.RUnlock()
			}
		}()
	})
}

// SourceEdit is a mutator the self-test can install to change the hub tree on
// a cadence.
type SourceEdit func(root string) error

// SetSourceEdit installs a mutator run by EditSource.
func (h *Hub) SetSourceEdit(fn SourceEdit) {
	h.mu.Lock()
	h.sourceEdit = fn
	h.mu.Unlock()
}

// EditSource runs the installed source mutator once. It is exported so a
// self-test loop can drive edits on its own schedule.
func (h *Hub) EditSource() error {
	h.mu.RLock()
	fn := h.sourceEdit
	root := h.cfg.Root
	h.mu.RUnlock()
	if fn == nil {
		return nil
	}
	return fn(root)
}

// Faults returns the active fault spec.
func (h *Hub) Faults() *FaultSpec {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.faults == nil {
		return nil
	}
	cp := *h.faults
	return &cp
}

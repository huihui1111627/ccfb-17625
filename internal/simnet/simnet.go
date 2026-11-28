// Package simnet models the radio link between the hub and the robots.
//
// The hub and every robot live in the same process; the only thing between
// them is a rate-limited, lossy, reconnectable pipe. Bytes handed to a link
// are accounted in both directions, so the transfer statistics the UI shows
// are true network bytes, not estimates.
package simnet

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// Budget is the per-link bandwidth and failure model.
type Budget struct {
	UpBps   int64         `json:"up_bps"`   // robot -> hub bytes per second
	DownBps int64         `json:"down_bps"` // hub -> robot bytes per second
	RTT     time.Duration `json:"rtt"`      // per message round trip time
	Chunk   int64         `json:"chunk"`    // max payload bytes moved per tick
}

// DefaultBudget is a realistic tunnel relay: ~1.6 Mbit/s each way, 90 ms RTT.
func DefaultBudget() Budget {
	return Budget{UpBps: 200 << 10, DownBps: 200 << 10, RTT: 90 * time.Millisecond, Chunk: 64 << 10}
}

// ErrDown is returned when the link is out of service.
var ErrDown = errors.New("simnet: link is down")

// ErrPacket is returned when a single message is lost.
var ErrPacket = errors.New("simnet: packet lost")

// Stats snapshots visible counters.
type Stats struct {
	Down    int64   `json:"down"`     // bytes pushed hub -> robot
	Up      int64   `json:"up"`       // bytes pushed robot -> hub
	DownBps float64 `json:"down_bps"` // recent delivery rate, hub -> robot
	UpBps   float64 `json:"up_bps"`   // recent delivery rate, robot -> hub
	Due     bool    `json:"down_now"`
	Outages int64   `json:"outages"`
	Lost    int64   `json:"lost"`
}

// Link is one robot's connection. It models a timed outage or a dropped packet
// and comes back with a new round trip; the engine keeps its retry cursor, not
// the link.
type Link struct {
	name string
	b    Budget
	rnd  *rand.Rand

	mu        sync.Mutex
	downBytes int64
	upBytes   int64
	downWin   int64
	upWin     int64
	winAt     time.Time
	rateAt    time.Time
	downRate  float64
	upRate    float64
	lastRate  time.Time

	downUntil time.Time
	suspended bool
	outages   int64
	lost      int64

	gapEvery int // drop one message after every N messages, 0 = never
	gapCount int
}

// NewLink builds a link for one robot.
func NewLink(name string, b Budget, seed uint64) *Link {
	if b.UpBps <= 0 {
		b.UpBps = 1
	}
	if b.DownBps <= 0 {
		b.DownBps = 1
	}
	if b.Chunk <= 0 {
		b.Chunk = 1 << 20
	}
	now := time.Now()
	return &Link{
		name:     name,
		b:        b,
		rnd:      rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		winAt:    now,
		rateAt:   now,
		lastRate: now,
	}
}

// Name is the robot's name.
func (l *Link) Name() string { return l.name }

// SetBudget adjusts the bandwidth. Takes effect on the next exchange.
func (l *Link) SetBudget(b Budget) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if b.UpBps > 0 {
		l.b.UpBps = b.UpBps
	}
	if b.DownBps > 0 {
		l.b.DownBps = b.DownBps
	}
	l.b.RTT = b.RTT
	if b.Chunk > 0 {
		l.b.Chunk = b.Chunk
	}
}

// Budget returns the configured bandwidth.
func (l *Link) Budget() Budget {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b
}

// Down reports whether the link is out of service right now.
func (l *Link) Down() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.isDownLocked(time.Now())
}

func (l *Link) isDownLocked(now time.Time) bool {
	if l.suspended {
		return true
	}
	return now.Before(l.downUntil)
}

// Outage takes the link out of service for d. Repeated calls extend it.
func (l *Link) Outage(d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	until := time.Now().Add(d)
	if until.After(l.downUntil) {
		l.downUntil = until
	}
	l.outages++
}

// Heal brings the link back immediately.
func (l *Link) Heal() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.downUntil = time.Time{}
}

// Suspend keeps the link down until Resume is called.
func (l *Link) Suspend() { l.mu.Lock(); l.suspended = true; l.mu.Unlock() }

// Resume clears a suspend.
func (l *Link) Resume() { l.mu.Lock(); l.suspended = false; l.mu.Unlock() }

// LostAfter drops one message after every n messages. Zero disables loss.
func (l *Link) LostAfter(n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.gapEvery = n
	l.gapCount = 0
}

// Stats returns the current counters.
func (l *Link) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sampleLocked(time.Now())
	return Stats{
		Down:    l.downBytes,
		Up:      l.upBytes,
		DownBps: l.downRate,
		UpBps:   l.upRate,
		Due:     l.isDownLocked(time.Now()),
		Outages: l.outages,
		Lost:    l.lost,
	}
}

// Push moves a message hub -> robot: req goes down, the robot's reply goes up
// (down for the request, up for the reply).
// The returned waste is bytes charged twice because a whole message was
// dropped (the caller retries).
func (l *Link) Push(ctx context.Context, reqBytes, respBytes int64) (waste int64, err error) {
	return l.exchange(ctx, reqBytes, true, respBytes, false)
}

// Pull moves a message robot -> hub: req goes up, the reply goes down.
func (l *Link) Pull(ctx context.Context, reqBytes, respBytes int64) (waste int64, err error) {
	return l.exchange(ctx, reqBytes, false, respBytes, true)
}

func (l *Link) exchange(ctx context.Context, req int64, reqDown bool, resp int64, respDown bool) (int64, error) {
	var wasted int64
	if req > 0 {
		if err := l.deliver(ctx, req, reqDown); err != nil {
			if errors.Is(err, ErrPacket) {
				wasted += req
			}
			return wasted, err
		}
	}
	l.mu.Lock()
	rtt := l.b.RTT
	down := l.isDownLocked(time.Now())
	l.mu.Unlock()
	if down {
		return wasted, ErrDown
	}
	if rtt > 0 {
		if err := sleepCtx(ctx, rtt); err != nil {
			return wasted, err
		}
	}
	if resp > 0 {
		if err := l.deliver(ctx, resp, respDown); err != nil {
			if errors.Is(err, ErrPacket) {
				wasted += resp
			}
			return wasted, err
		}
	}
	return wasted, nil
}

// deliver charges n bytes to the meter (downlink when isDown) and
// returns ErrPacket if this message was chosen to be lost. Loss is decided per
// message, not per bandwidth slice. Bytes lost on the
// radio are still charged: they were transmitted.
func (l *Link) deliver(ctx context.Context, n int64, isDown bool) error {
	if n <= 0 {
		return nil
	}
	l.mu.Lock()
	rate := l.b.DownBps
	if !isDown {
		rate = l.b.UpBps
	}
	l.mu.Unlock()
	l.mu.Lock()
	drop := false
	if l.gapEvery > 0 {
		l.gapCount++
		if l.gapCount >= l.gapEvery {
			l.gapCount = 0
			drop = true
			l.lost++
		}
	}
	l.mu.Unlock()
	remaining := n
	for remaining > 0 {
		piece := l.b.Chunk
		if piece <= 0 || piece > remaining {
			piece = remaining
		}
		wait := time.Duration(float64(piece) / float64(rate) * float64(time.Second))
		if wait < time.Millisecond {
			wait = time.Millisecond
		}
		if err := sleepCtx(ctx, wait); err != nil {
			return err
		}
		l.mu.Lock()
		if l.isDownLocked(time.Now()) {
			l.mu.Unlock()
			return ErrDown
		}
		if isDown {
			l.downBytes += piece
			l.downWin += piece
		} else {
			l.upBytes += piece
			l.upWin += piece
		}
		l.sampleLocked(time.Now())
		l.mu.Unlock()
		remaining -= piece
	}
	if drop {
		// The whole message was transmitted and lost, so all of its bytes
		// are charged to the meter; the caller retries.
		return ErrPacket
	}
	return nil
}

// sampleLocked updates the one-second moving rates shown in the UI.
func (l *Link) sampleLocked(now time.Time) {
	el := now.Sub(l.rateAt)
	if el < 200*time.Millisecond {
		return
	}
	l.downRate = float64(l.downWin) / el.Seconds()
	l.upRate = float64(l.upWin) / el.Seconds()
	l.downWin, l.upWin = 0, 0
	l.rateAt = now
}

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

// WaitUp blocks until the link is usable or ctx ends, polling every 25 ms.
// The engine uses it around retries so a disconnect pauses instead of failing.
func (l *Link) WaitUp(ctx context.Context) error {
	for {
		if !l.Down() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// FormatBytes renders a byte count for logs and the UI.
func FormatBytes(n int64) string {
	const unit = 1024
	if n < unit && n > -unit {
		return fmt.Sprintf("%d B", n)
	}
	sign := ""
	if n < 0 {
		sign = "-"
		n = -n
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%s%.2f %cB", sign, float64(n)/float64(div), "KMGTPE"[exp])
}

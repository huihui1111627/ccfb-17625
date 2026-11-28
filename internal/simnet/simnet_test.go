package simnet

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAccountingExact(t *testing.T) {
	l := NewLink("r", Budget{UpBps: 4 << 20, DownBps: 8 << 20, RTT: time.Millisecond, Chunk: 1 << 20}, 1)
	if _, err := l.Push(context.Background(), 4000, 20); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Pull(context.Background(), 1000, 500); err != nil {
		t.Fatal(err)
	}
	st := l.Stats()
	if st.Down != 4500 || st.Up != 1020 {
		t.Fatalf("push: req=4000 down, resp=20 up; pull: req=1000 up, resp=500 down; got %+v", st)
	}
}

func TestRateIsRespected(t *testing.T) {
	// 10 KiB at 10 KiB/s takes about a second. Allow generous slack for
	// scheduler jitter but reject a free link.
	l := NewLink("r", Budget{UpBps: 10 << 10, DownBps: 10 << 10, RTT: 0, Chunk: 4096}, 1)
	start := time.Now()
	if _, err := l.Push(context.Background(), 10<<10, 0); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el < 900*time.Millisecond {
		t.Fatalf("10 KiB at 10 KiB/s took only %v", el)
	}
}

func TestOutageAndHeal(t *testing.T) {
	l := NewLink("r", Budget{UpBps: 1 << 30, DownBps: 1 << 30, RTT: time.Millisecond, Chunk: 1 << 20}, 1)
	l.Outage(200 * time.Millisecond)
	if _, err := l.Push(context.Background(), 10, 10); !errors.Is(err, ErrDown) {
		t.Fatalf("expected ErrDown, got %v", err)
	}
	if !l.Down() {
		t.Fatal("Down() false during outage")
	}
	if err := l.WaitUp(context.Background()); err != nil {
		t.Fatalf("WaitUp: %v", err)
	}
	l.Heal()
	if _, err := l.Push(context.Background(), 10, 10); err != nil {
		t.Fatalf("after heal: %v", err)
	}
}

func TestPacketLossChargesBytes(t *testing.T) {
	l := NewLink("r", Budget{UpBps: 1 << 30, DownBps: 1 << 30, RTT: time.Millisecond, Chunk: 1 << 20}, 1)
	// Drop every second message: the first goes through and the second is
	// lost, then the third goes through again.
	l.LostAfter(2)
	if _, err := l.Push(context.Background(), 100, 0); err != nil {
		t.Fatalf("first message: %v", err)
	}
	st := l.Stats()
	before := st.Down
	_, err := l.Push(context.Background(), 1000, 0)
	if !errors.Is(err, ErrPacket) {
		t.Fatalf("expected ErrPacket, got %v", err)
	}
	st = l.Stats()
	if st.Down-before != 1000 || st.Lost != 1 {
		t.Fatalf("a lost message was still transmitted and must be charged: %+v (before %d)", st, before)
	}
	if _, err := l.Push(context.Background(), 100, 0); err != nil {
		t.Fatalf("third message: %v", err)
	}
	if got := l.Stats().Lost; got != 1 {
		t.Fatalf("loss counter %d", got)
	}
}

func TestContextCancel(t *testing.T) {
	l := NewLink("r", Budget{UpBps: 1 << 10, DownBps: 1 << 10, RTT: time.Second, Chunk: 256}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.Push(ctx, 1<<20, 0); err == nil {
		t.Fatal("expected cancellation")
	}
}

func TestFormatBytes(t *testing.T) {
	for n, want := range map[int64]string{
		0: "0 B", 999: "999 B", 1024: "1.00 KB", 1500: "1.46 KB", 1 << 20: "1.00 MB", -2048: "-2.00 KB",
	} {
		if got := FormatBytes(n); got != want {
			t.Errorf("FormatBytes(%d)=%q want %q", n, got, want)
		}
	}
}

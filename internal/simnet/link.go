// Package simnet 模拟管廊里带宽很小的无线中继链路:
// 限速(令牌节流) + 随机中断(断网), 并统计实际通过的字节数。
// 中心和机器人在同一进程里, 所有"网络传输"都经过 Link 计费。
package simnet

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

// ErrDropped 传输中途链路中断(模拟断网)。
var ErrDropped = errors.New("链路中断(模拟断网)")

// Link 一条中心到某台机器人的模拟链路。
type Link struct {
	rateBps  int64
	dropProb float64
	rng      *rand.Rand

	mu      sync.Mutex
	total   int64
	speed   float64
	lastAdd time.Time
}

// NewLink 创建链路。rateBps 为限速(字节/秒, <=0 不限速),
// dropProb 为每次传输随机中断的概率。
func NewLink(rateBps int64, dropProb float64, seed int64) *Link {
	return &Link{
		rateBps:  rateBps,
		dropProb: dropProb,
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// Send 模拟传输 n 字节: 按限速耗时, 可能在中途断网。
// 无论成功失败, 已经"上了线"的字节都计入 Total(断网重传会浪费流量)。
func (l *Link) Send(n int64) error {
	if n <= 0 {
		return nil
	}
	failAt := int64(-1)
	l.mu.Lock()
	if l.dropProb > 0 && l.rng.Float64() < l.dropProb {
		failAt = 1 + l.rng.Int63n(n)
	}
	l.mu.Unlock()
	toSend := n
	if failAt >= 0 {
		toSend = failAt
	}
	l.throttle(toSend)
	if failAt >= 0 {
		return ErrDropped
	}
	return nil
}

func (l *Link) throttle(n int64) {
	if l.rateBps <= 0 {
		l.add(n, 0)
		return
	}
	slice := l.rateBps / 20 // 约 50ms 一片, 让速度表平滑
	if slice < 64<<10 {
		slice = 64 << 10
	}
	rem := n
	for rem > 0 {
		s := rem
		if s > slice {
			s = slice
		}
		d := time.Duration(s) * time.Second / time.Duration(l.rateBps)
		t0 := time.Now()
		time.Sleep(d)
		l.add(s, time.Since(t0))
		rem -= s
	}
}

func (l *Link) add(n int64, el time.Duration) {
	l.mu.Lock()
	l.total += n
	l.lastAdd = time.Now()
	if el > 0 {
		inst := float64(n) / el.Seconds()
		if l.speed == 0 {
			l.speed = inst
		} else {
			l.speed = 0.6*l.speed + 0.4*inst
		}
	}
	l.mu.Unlock()
}

// Total 链路累计通过的字节数(含断网浪费的部分)。
func (l *Link) Total() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total
}

// Speed 当前传输速度(字节/秒), 空闲超过 2 秒归零。
func (l *Link) Speed() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Since(l.lastAdd) > 2*time.Second {
		return 0
	}
	return l.speed
}

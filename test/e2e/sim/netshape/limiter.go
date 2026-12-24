package netshape

import (
	"context"
	"io"
	"sync"
	"time"
)

const chunkBytes = 64 * 1024

type sampleBucket struct {
	at    time.Time
	bytes int64
}

// Limiter implements a fair-queued virtual-time bandwidth shaper for 1,000:1 scaled NIXL streams.
// When multiple goroutines stream concurrently through the same Limiter, their 64 KB chunks
// contend realistically for the shared Mbps pipe (1 Mbps scaled == 1 Gbps production).
type Limiter struct {
	mu          sync.Mutex
	rateMbps    float64
	rtt         time.Duration
	nextFree    time.Time
	totalBytes  int64
	recent      []sampleBucket
}

// NewLimiter constructs a shared metro-link shaper (e.g., rateMbps=100, rttMs=1.0).
func NewLimiter(rateMbps float64, rttMs float64) *Limiter {
	return &Limiter{
		rateMbps: rateMbps,
		rtt:      time.Duration(rttMs * float64(time.Millisecond)),
	}
}

// WaitRTT sleeps for the configured one-way/round-trip fiber propagation delay.
func (l *Limiter) WaitRTT(ctx context.Context) error {
	if l == nil || l.rtt <= 0 {
		return nil
	}
	timer := time.NewTimer(l.rtt)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ReserveBytes reserves wire transmission time for n bytes and sleeps until the chunk's slot arrives.
func (l *Limiter) ReserveBytes(ctx context.Context, n int) error {
	if l == nil || n <= 0 {
		return nil
	}

	l.mu.Lock()
	now := time.Now()
	l.totalBytes += int64(n)
	l.recent = append(l.recent, sampleBucket{at: now, bytes: int64(n)})
	cutoff := now.Add(-2 * time.Second)
	keep := 0
	for keep < len(l.recent) && l.recent[keep].at.Before(cutoff) {
		keep++
	}
	if keep > 0 {
		l.recent = l.recent[keep:]
	}

	if l.rateMbps <= 0 {
		l.mu.Unlock()
		return nil
	}

	bits := float64(n) * 8.0
	bps := l.rateMbps * 1_000_000.0
	txDur := time.Duration((bits / bps) * float64(time.Second))

	if l.nextFree.Before(now) {
		l.nextFree = now
	}
	waitDur := l.nextFree.Sub(now)
	l.nextFree = l.nextFree.Add(txDur)
	l.mu.Unlock()

	if waitDur <= 0 {
		return nil
	}
	timer := time.NewTimer(waitDur)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// EffectiveGbps returns the rolling 2-second throughput converted back to production Gbps (1 Mbps scaled == 1 Gbps).
func (l *Limiter) EffectiveGbps() (gbps float64, totalScaledGB float64) {
	if l == nil {
		return 0, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-2 * time.Second)
	var windowBytes int64
	for _, s := range l.recent {
		if !s.at.Before(cutoff) {
			windowBytes += s.bytes
		}
	}
	// windowBytes over 2.0 seconds -> bits/sec -> Mbps (which equals production Gbps at 1,000:1 scale).
	gbps = (float64(windowBytes) * 8.0) / 2.0 / 1_000_000.0
	// 1,000:1 scaled: 1 MB (1,000,000 bytes) == 1.0 GB production KV state.
	totalScaledGB = float64(l.totalBytes) / 1_000_000.0
	return gbps, totalScaledGB
}

type pacedReader struct {
	ctx context.Context
	src io.Reader
	lim *Limiter
}

// WrapReader paces reads in 64 KB increments through the shared link Limiter.
func (l *Limiter) WrapReader(ctx context.Context, src io.Reader) io.Reader {
	if l == nil {
		return src
	}
	return &pacedReader{ctx: ctx, src: src, lim: l}
}

func (p *pacedReader) Read(buf []byte) (int, error) {
	if len(buf) > chunkBytes {
		buf = buf[:chunkBytes]
	}
	n, err := p.src.Read(buf)
	if n > 0 {
		if werr := p.lim.ReserveBytes(p.ctx, n); werr != nil {
			return n, werr
		}
	}
	return n, err
}

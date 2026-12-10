package stream

import (
	"context"
	"sync"
	"time"
)

const clockSamples = 16

// ClockOffset is the server's clock against this host's, measured from the stream's own
// pings: of the latest samples on the current connection, the one with the shortest round
// trip.
type ClockOffset struct {
	// Offset is the server's clock minus this host's: add it to a local time to read that
	// instant on the server's clock.
	Offset time.Duration
	// Uncertainty is half the sample's round trip; the true offset lies within
	// Offset ± Uncertainty.
	Uncertainty time.Duration
	// MeasuredAt is when the sample's pong arrived, on this host's clock.
	MeasuredAt time.Time
}

func offsetSample(t0, t3 time.Time, recvUS, sendUS int64) ClockOffset {
	rtt := t3.Sub(t0) - time.Duration(sendUS-recvUS)*time.Microsecond
	if rtt < 0 {
		rtt = 0
	}
	offsetUS := ((recvUS - t0.UnixMicro()) + (sendUS - t3.UnixMicro())) / 2
	return ClockOffset{
		Offset:      time.Duration(offsetUS) * time.Microsecond,
		Uncertainty: rtt / 2,
		MeasuredAt:  t3,
	}
}

type clockEstimator struct {
	samples []ClockOffset
}

func (c *clockEstimator) add(o ClockOffset) {
	c.samples = append(c.samples, o)
	if len(c.samples) > clockSamples {
		c.samples = c.samples[len(c.samples)-clockSamples:]
	}
}

func (c *clockEstimator) best() (ClockOffset, bool) {
	if len(c.samples) == 0 {
		return ClockOffset{}, false
	}
	best := c.samples[0]
	for _, o := range c.samples[1:] {
		if o.Uncertainty <= best.Uncertainty {
			best = o
		}
	}
	return best, true
}

type limiter struct {
	mu     sync.Mutex
	rate   float64
	tokens float64
	last   time.Time
}

func newLimiter(perSecond int) *limiter {
	if perSecond <= 0 {
		perSecond = 20
	}
	return &limiter{rate: float64(perSecond), tokens: float64(perSecond)}
}

func (l *limiter) wait(ctx context.Context) error {
	l.mu.Lock()
	now := time.Now()
	if !l.last.IsZero() {
		l.tokens = min(l.rate, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	}
	l.last = now
	l.tokens--
	delay := time.Duration(0)
	if l.tokens < 0 {
		delay = time.Duration(-l.tokens / l.rate * float64(time.Second))
	}
	l.mu.Unlock()
	if delay == 0 {
		return nil
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		l.tokens++
		l.mu.Unlock()
		return ctx.Err()
	}
}

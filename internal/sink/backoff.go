package sink

import (
	"context"
	"math/rand/v2"
	"time"
)

// Backoff is a capped exponential backoff with full jitter.
type Backoff struct {
	Initial time.Duration
	Max     time.Duration
	attempt int
}

// Wait sleeps for the next interval or returns ctx.Err().
func (b *Backoff) Wait(ctx context.Context) error {
	d := b.Initial << min(b.attempt, 16)
	if d <= 0 || d > b.Max {
		d = b.Max
	}
	b.attempt++
	d = d/2 + rand.N(d/2+1)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

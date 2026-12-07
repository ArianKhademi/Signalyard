package loadgen

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
)

// Signal names.
const (
	Logs    = "logs"
	Traces  = "traces"
	Metrics = "metrics"
)

// AllSignals in report order.
var AllSignals = []string{Logs, Traces, Metrics}

// Config configures a load run.
type Config struct {
	Endpoint     string        // OTLP/gRPC endpoint, host:port
	Rate         int           // target events per second across all signals
	Duration     time.Duration // load phase length
	Mix          map[string]float64
	Batch        int // events per OTLP request
	Workers      int
	Connections  int // gRPC connections, shared round-robin by workers
	MetricSeries int
	RunID        string
	Environment  string
	// GiveUpAfter bounds retries of one request; after that its events are
	// counted as failed (never acknowledged by the Collector).
	GiveUpAfter time.Duration
}

// Generator runs the load phase.
type Generator struct {
	cfg   Config
	log   *slog.Logger
	conns []*grpc.ClientConn
	seq   map[string]*atomic.Int64
	acked *Ledger
	probe *Prober

	requests, retries, failedRequests atomic.Int64
}

// NewGenerator dials the Collector.
func NewGenerator(cfg Config, ledger *Ledger, prober *Prober, log *slog.Logger) (*Generator, error) {
	g := &Generator{cfg: cfg, log: log, acked: ledger, probe: prober, seq: map[string]*atomic.Int64{}}
	for _, s := range AllSignals {
		g.seq[s] = &atomic.Int64{}
	}
	for i := 0; i < max(cfg.Connections, 1); i++ {
		c, err := grpc.NewClient(cfg.Endpoint,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(64<<20)))
		if err != nil {
			return nil, err
		}
		g.conns = append(g.conns, c)
	}
	return g, nil
}

// Close closes the gRPC connections.
func (g *Generator) Close() {
	for _, c := range g.conns {
		_ = c.Close()
	}
}

// Stats summarizes the load phase.
type Stats struct {
	Requests       int64   `json:"requests"`
	Retries        int64   `json:"retries"`
	FailedRequests int64   `json:"failed_requests"`
	Seconds        float64 `json:"seconds"`
}

// Run generates load until ctx ends or cfg.Duration elapses.
func (g *Generator) Run(ctx context.Context) Stats {
	ctx, cancel := context.WithTimeout(ctx, g.cfg.Duration)
	defer cancel()
	lim := rate.NewLimiter(rate.Limit(g.cfg.Rate), g.cfg.Batch)
	// Series are assigned round-robin to workers; a worker owns its series so
	// each series' samples are sent in order.
	owned := make([][]*seriesState, g.cfg.Workers)
	for i := 0; i < g.cfg.MetricSeries; i++ {
		w := i % g.cfg.Workers
		owned[w] = append(owned[w], &seriesState{id: i})
	}
	// One picker shared by all workers keeps the mix exact even when each
	// worker sends only a few requests.
	pk := &lockedPicker{p: newPicker(g.cfg.Mix, g.cfg.MetricSeries > 0)}
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < g.cfg.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.worker(ctx, w, lim, pk, owned[w])
		}()
	}
	wg.Wait()
	return Stats{
		Requests:       g.requests.Load(),
		Retries:        g.retries.Load(),
		FailedRequests: g.failedRequests.Load(),
		Seconds:        time.Since(start).Seconds(),
	}
}

// pick chooses the next signal with smooth weighted round robin.
type picker struct {
	weights map[string]float64
	current map[string]float64
	total   float64
}

func newPicker(mix map[string]float64, hasSeries bool) *picker {
	p := &picker{weights: map[string]float64{}, current: map[string]float64{}}
	for _, s := range AllSignals {
		w := mix[s]
		if s == Metrics && !hasSeries {
			w = 0
		}
		if w > 0 {
			p.weights[s] = w
			p.total += w
		}
	}
	return p
}

func (p *picker) next() string {
	best, bestV := "", -1.0
	for _, s := range AllSignals {
		w, ok := p.weights[s]
		if !ok {
			continue
		}
		p.current[s] += w
		if p.current[s] > bestV {
			best, bestV = s, p.current[s]
		}
	}
	p.current[best] -= p.total
	return best
}

type lockedPicker struct {
	mu sync.Mutex
	p  *picker
}

func (l *lockedPicker) next() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.p.next()
}

// worker sends requests. Metric series are owned by one worker each so their
// samples go out in order; series is this worker's share. A worker with no
// series sends a log batch when metrics are picked (main requires enough
// series that this does not happen).
func (g *Generator) worker(ctx context.Context, id int, lim *rate.Limiter, pk *lockedPicker, series []*seriesState) {
	conn := g.conns[id%len(g.conns)]
	logsC := collogspb.NewLogsServiceClient(conn)
	traceC := coltracepb.NewTraceServiceClient(conn)
	metricsC := colmetricspb.NewMetricsServiceClient(conn)
	if len(pk.p.weights) == 0 {
		return
	}
	n := g.cfg.Batch
	for ctx.Err() == nil {
		if err := lim.WaitN(ctx, n); err != nil {
			return
		}
		sig := pk.next()
		if sig == Metrics && len(series) == 0 {
			sig = Logs
		}
		now := time.Now()
		switch sig {
		case Logs:
			first := g.seq[Logs].Add(int64(n)) - int64(n)
			req := g.buildLogs(first, n, now)
			ok := g.send(ctx, func(c context.Context) error { _, err := logsC.Export(c, req); return err })
			g.acked.Range(Logs, first, n, ok)
			if ok {
				g.probe.AddRange(Logs, first, n, now)
			}
		case Traces:
			first := g.seq[Traces].Add(int64(n)) - int64(n)
			req := g.buildSpans(first, n, now)
			ok := g.send(ctx, func(c context.Context) error { _, err := traceC.Export(c, req); return err })
			g.acked.Range(Traces, first, n, ok)
			if ok {
				g.probe.AddRange(Traces, first, n, now)
			}
		case Metrics:
			req, pts := g.buildMetrics(series, n, now)
			ok := g.send(ctx, func(c context.Context) error { _, err := metricsC.Export(c, req); return err })
			g.acked.Points(pts, ok)
			if ok {
				g.probe.AddPoints(pts, now)
			}
		}
	}
}

// send exports one request, retrying transient failures with the same bytes
// until it succeeds or GiveUpAfter passes. Once the load phase has ended the
// request still runs to completion (the events already have sequence numbers
// and must be either acknowledged or counted as failed).
func (g *Generator) send(ctx context.Context, export func(context.Context) error) bool {
	g.requests.Add(1)
	deadline := time.Now().Add(g.cfg.GiveUpAfter)
	backoff := 100 * time.Millisecond
	for attempt := 0; ; attempt++ {
		c, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		err := export(c)
		cancel()
		if err == nil {
			return true
		}
		switch status.Code(err) {
		case codes.InvalidArgument, codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated:
			g.log.Error("export rejected permanently", "err", err)
			g.failedRequests.Add(1)
			return false
		}
		if time.Now().After(deadline) {
			g.log.Error("export gave up", "err", err, "attempts", attempt+1)
			g.failedRequests.Add(1)
			return false
		}
		if attempt == 0 || attempt%20 == 0 {
			g.log.Warn("export failed, retrying", "err", err, "attempt", attempt+1)
		}
		g.retries.Add(1)
		time.Sleep(backoff/2 + rand.N(backoff/2))
		backoff = min(backoff*2, 2*time.Second)
	}
}

// Ledger records which sequence numbers the Collector acknowledged.
type Ledger struct {
	mu      sync.Mutex
	acked   map[string]*Bitset
	failed  map[string]int64
	series  map[int]*Bitset // metrics: per-series seqs
	maxSeq  map[string]int64
	pointsN int64
	firstMs int64
	lastMs  int64
}

// NewLedger returns an empty ledger.
func NewLedger() *Ledger {
	return &Ledger{acked: map[string]*Bitset{Logs: {}, Traces: {}}, failed: map[string]int64{}, series: map[int]*Bitset{}, maxSeq: map[string]int64{}}
}

// Range records a contiguous range of log or span seqs.
func (l *Ledger) Range(sig string, first int64, n int, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.maxSeq[sig] = max(l.maxSeq[sig], first+int64(n))
	if !ok {
		l.failed[sig] += int64(n)
		return
	}
	for i := int64(0); i < int64(n); i++ {
		l.acked[sig].Set(first + i)
	}
}

// Points records metric samples.
func (l *Ledger) Points(pts []metricPoint, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !ok {
		l.failed[Metrics] += int64(len(pts))
		return
	}
	for _, p := range pts {
		b := l.series[p.series]
		if b == nil {
			b = &Bitset{}
			l.series[p.series] = b
		}
		b.Set(p.seq)
		l.pointsN++
		if l.firstMs == 0 || p.tsMs < l.firstMs {
			l.firstMs = p.tsMs
		}
		l.lastMs = max(l.lastMs, p.tsMs)
	}
}

// Acked returns the number of acknowledged events for a signal.
func (l *Ledger) Acked(sig string) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sig == Metrics {
		return l.pointsN
	}
	return l.acked[sig].Count()
}

// Failed returns the number of events never acknowledged.
func (l *Ledger) Failed(sig string) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.failed[sig]
}

func (l *Ledger) String() string {
	return fmt.Sprintf("logs=%d traces=%d metrics=%d", l.Acked(Logs), l.Acked(Traces), l.Acked(Metrics))
}

// Bitset is a growable set of non-negative int64s.
type Bitset struct{ w []uint64 }

// Set adds i.
func (b *Bitset) Set(i int64) {
	k := int(i >> 6)
	for k >= len(b.w) {
		b.w = append(b.w, 0)
	}
	b.w[k] |= 1 << (uint(i) & 63)
}

// Has reports whether i is in the set.
func (b *Bitset) Has(i int64) bool {
	k := int(i >> 6)
	return k < len(b.w) && b.w[k]&(1<<(uint(i)&63)) != 0
}

// Count returns the number of members.
func (b *Bitset) Count() int64 {
	var n int64
	for _, w := range b.w {
		for ; w != 0; w &= w - 1 {
			n++
		}
	}
	return n
}

// Len returns one past the largest possible member.
func (b *Bitset) Len() int64 { return int64(len(b.w)) * 64 }

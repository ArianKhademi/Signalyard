package loadgen

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
)

// Prober measures emit-to-queryable latency. A sample of acknowledged events
// (every Nth sequence number) is registered with its emit time; a poller per
// signal searches storage for pending probes every Interval and records the
// latency when a probe is first returned by a search. Latency therefore
// includes Collector batching, Kafka, consumer batching, the storage write and
// (for OpenSearch) the index refresh, and is an upper bound with a resolution
// of Interval plus one query round trip.
type Prober struct {
	OS       *opensearch.Client
	Prom     *promAPI
	RunID    string
	Every    map[string]int64
	Interval time.Duration
	Timeout  time.Duration
	Log      *slog.Logger

	mu       sync.Mutex
	pending  map[string]map[int64]time.Time // logs/traces: seq → emit
	mpending map[int][]mprobe               // metrics: series → probes in seq order
	lat      map[string][]float64           // milliseconds
	samples  []ProbeSample
	timeouts map[string]int
	errors   map[string]int
}

type mprobe struct {
	seq  int64
	emit time.Time
}

// NewProber returns a prober. promURL is the Prometheus base URL.
func NewProber(os *opensearch.Client, promURL, runID string, every map[string]int64, log *slog.Logger) *Prober {
	return &Prober{
		OS: os, Prom: &promAPI{url: promURL, http: &http.Client{Timeout: 10 * time.Second}},
		RunID: runID, Every: every, Interval: 50 * time.Millisecond, Timeout: 3 * time.Minute, Log: log,
		pending:  map[string]map[int64]time.Time{Logs: {}, Traces: {}},
		mpending: map[int][]mprobe{},
		lat:      map[string][]float64{},
		timeouts: map[string]int{},
		errors:   map[string]int{},
	}
}

// AddRange registers the probes in an acknowledged range of log/span seqs.
func (p *Prober) AddRange(sig string, first int64, n int, emit time.Time) {
	every := p.Every[sig]
	if every <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	start := first + (every-first%every)%every
	for s := start; s < first+int64(n); s += every {
		p.pending[sig][s] = emit
	}
}

// AddPoints registers metric probes.
func (p *Prober) AddPoints(pts []metricPoint, emit time.Time) {
	every := p.Every[Metrics]
	if every <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pt := range pts {
		if pt.seq%every == 0 {
			p.mpending[pt.series] = append(p.mpending[pt.series], mprobe{pt.seq, emit})
		}
	}
}

// Pending returns the number of probes not yet seen.
func (p *Prober) Pending() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.pending[Logs]) + len(p.pending[Traces])
	for _, ps := range p.mpending {
		n += len(ps)
	}
	return n
}

// Run polls until ctx ends.
func (p *Prober) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, sig := range []string{Logs, Traces} {
		if p.Every[sig] <= 0 {
			continue
		}
		wg.Add(1)
		go func() { defer wg.Done(); p.loop(ctx, sig, p.pollDocs) }()
	}
	if p.Every[Metrics] > 0 {
		wg.Add(1)
		go func() { defer wg.Done(); p.loop(ctx, Metrics, p.pollMetrics) }()
	}
	wg.Wait()
}

func (p *Prober) loop(ctx context.Context, sig string, poll func(context.Context, string) error) {
	t := time.NewTicker(p.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if err := poll(ctx, sig); err != nil && ctx.Err() == nil {
			p.mu.Lock()
			p.errors[sig]++
			n := p.errors[sig]
			p.mu.Unlock()
			if n%100 == 1 {
				p.Log.Warn("probe query failed", "signal", sig, "err", err, "failures", n)
			}
		}
		p.expire(sig)
	}
}

func (p *Prober) expire(sig string) {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if sig == Metrics {
		for s, ps := range p.mpending {
			i := 0
			for i < len(ps) && now.Sub(ps[i].emit) > p.Timeout {
				i++
			}
			p.timeouts[Metrics] += i
			p.mpending[s] = ps[i:]
		}
		return
	}
	for seq, emit := range p.pending[sig] {
		if now.Sub(emit) > p.Timeout {
			delete(p.pending[sig], seq)
			p.timeouts[sig]++
		}
	}
}

const maxProbeBatch = 1000

func (p *Prober) pollDocs(ctx context.Context, sig string) error {
	p.mu.Lock()
	seqs := make([]int64, 0, len(p.pending[sig]))
	for s := range p.pending[sig] {
		seqs = append(seqs, s)
	}
	p.mu.Unlock()
	if len(seqs) == 0 {
		return nil
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	if len(seqs) > maxProbeBatch {
		seqs = seqs[:maxProbeBatch] // oldest first
	}
	index := "logs-*"
	if sig == Traces {
		index = "spans-*"
	}
	body := map[string]any{
		"size":             len(seqs),
		"_source":          false,
		"docvalue_fields":  []string{"loadgen.seq"},
		"track_total_hits": false,
		"query": map[string]any{"bool": map[string]any{"filter": []any{
			map[string]any{"term": map[string]any{"loadgen.run_id": p.RunID}},
			map[string]any{"terms": map[string]any{"loadgen.seq": seqs}},
		}}},
	}
	var res struct {
		Hits struct {
			Hits []struct {
				Fields map[string][]json.Number `json:"fields"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := p.OS.Do(ctx, http.MethodPost, "/"+index+"/_search?ignore_unavailable=true&allow_no_indices=true", body, &res); err != nil {
		return err
	}
	seen := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, h := range res.Hits.Hits {
		vals := h.Fields["loadgen.seq"]
		if len(vals) == 0 {
			continue
		}
		s, err := vals[0].Int64()
		if err != nil {
			continue
		}
		if emit, ok := p.pending[sig][s]; ok {
			p.record(sig, emit, seen)
			delete(p.pending[sig], s)
		}
	}
	return nil
}

func (p *Prober) pollMetrics(ctx context.Context, _ string) error {
	if p.Pending() == 0 {
		return nil
	}
	q := fmt.Sprintf(`max by (loadgen_series) (max_over_time(loadgen_seq{loadgen_run_id=%q}[10m]))`, p.RunID)
	// Evaluate slightly in the future so samples stamped a few ms ahead of
	// the wall clock (strictly increasing per-series timestamps) count.
	res, err := p.Prom.query(ctx, q, time.Now().Add(time.Second))
	if err != nil {
		return err
	}
	seen := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range res {
		id, ok := seriesNum(r.Metric["loadgen_series"])
		if !ok {
			continue
		}
		maxSeq, ok := parseFloatAny(r.Value[1])
		if !ok {
			continue
		}
		// A series is consumed in order (one partition, one consumer), so
		// every probe at or below the visible maximum is visible.
		ps := p.mpending[id]
		i := 0
		for i < len(ps) && float64(ps[i].seq) <= maxSeq {
			p.record(Metrics, ps[i].emit, seen)
			i++
		}
		p.mpending[id] = ps[i:]
	}
	return nil
}

// ProbeSample is one observed probe.
type ProbeSample struct {
	Signal string
	Emit   time.Time
	Seen   time.Time
}

// record must be called with p.mu held.
func (p *Prober) record(sig string, emit, seen time.Time) {
	p.lat[sig] = append(p.lat[sig], float64(seen.Sub(emit).Microseconds())/1000)
	p.samples = append(p.samples, ProbeSample{Signal: sig, Emit: emit, Seen: seen})
}

// Samples returns every observed probe in observation order.
func (p *Prober) Samples() []ProbeSample {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]ProbeSample(nil), p.samples...)
}

// LatencyStats summarizes probe latencies in milliseconds.
type LatencyStats struct {
	Probes   int     `json:"probes"`
	Timeouts int     `json:"timeouts"`
	Errors   int     `json:"query_errors"`
	P50      float64 `json:"p50_ms"`
	P95      float64 `json:"p95_ms"`
	P99      float64 `json:"p99_ms"`
	Max      float64 `json:"max_ms"`
	// CensoredAt is set when probes timed out: they rank as the timeout, so
	// a percentile equal to it means "at least this long".
	CensoredAt float64 `json:"censored_at_ms,omitempty"`
}

// Latency returns the summary for a signal. Timed-out probes stay in the
// distribution at the timeout value rather than being dropped, which would
// make a run with stuck data look faster.
func (p *Prober) Latency(sig string) LatencyStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return summarize(p.lat[sig], p.timeouts[sig], p.errors[sig], float64(p.Timeout.Milliseconds()))
}

func summarize(lat []float64, timeouts, errors int, timeoutMs float64) LatencyStats {
	xs := append([]float64(nil), lat...)
	for range timeouts {
		xs = append(xs, timeoutMs)
	}
	sort.Float64s(xs)
	st := LatencyStats{Probes: len(lat), Timeouts: timeouts, Errors: errors}
	if timeouts > 0 {
		st.CensoredAt = timeoutMs
	}
	if len(xs) == 0 {
		return st
	}
	st.P50, st.P95, st.P99, st.Max = Percentile(xs, 50), Percentile(xs, 95), Percentile(xs, 99), xs[len(xs)-1]
	return st
}

// Percentile returns the nearest-rank percentile of sorted xs.
func Percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(float64(len(sorted))*p/100)) - 1
	rank = max(0, min(rank, len(sorted)-1))
	return sorted[rank]
}

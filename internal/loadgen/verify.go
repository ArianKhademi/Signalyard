package loadgen

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
)

// SignalResult is the loss/duplicate accounting for one signal.
type SignalResult struct {
	// Emitted counts events given a sequence number.
	Emitted int64 `json:"emitted"`
	// Acked counts events the Collector acknowledged (export returned OK).
	Acked int64 `json:"acked"`
	// Failed counts events whose export never succeeded (retries exhausted).
	Failed int64 `json:"failed"`
	// StoredDistinct counts distinct acknowledged seqs found in storage.
	StoredDistinct int64 `json:"stored_distinct"`
	// Missing = Acked - StoredDistinct: acknowledged but not stored (loss).
	Missing int64 `json:"missing"`
	// Duplicates counts extra stored copies of a seq beyond the first, after
	// deduplication by document ID (should be 0).
	Duplicates int64 `json:"duplicates"`
	// StoredUnacked counts stored seqs whose export the generator considered
	// failed (the Collector wrote them but the response was lost).
	StoredUnacked int64 `json:"stored_unacked"`
	// Verified is false when the storage scan did not complete (for example
	// OpenSearch was unreachable); Missing and Duplicates are then not known.
	Verified bool `json:"verified"`
	// MissingSample lists up to 20 missing seqs for debugging.
	MissingSample []string     `json:"missing_sample,omitempty"`
	Latency       LatencyStats `json:"latency"`
}

// Verifier counts what reached storage for a run.
type Verifier struct {
	OS     *opensearch.Client
	Prom   *promAPI
	RunID  string
	Ledger *Ledger
}

// NewVerifier returns a verifier.
func NewVerifier(os *opensearch.Client, promURL, runID string, l *Ledger) *Verifier {
	return &Verifier{OS: os, Prom: &promAPI{url: promURL, http: &http.Client{Timeout: 60 * time.Second}}, RunID: runID, Ledger: l}
}

func docIndex(sig string) string {
	if sig == Traces {
		return "spans-*"
	}
	return "logs-*"
}

// Count returns the number of stored events for the run (fast, approximate
// for duplicates; used to wait for the pipeline to drain).
func (v *Verifier) Count(ctx context.Context, sig string) (int64, error) {
	if sig == Metrics {
		q := fmt.Sprintf(`sum(count_over_time(loadgen_seq{loadgen_run_id=%q}[1h]))`, v.RunID)
		res, err := v.Prom.query(ctx, q, time.Now().Add(time.Minute))
		if err != nil || len(res) == 0 {
			return 0, err
		}
		f, _ := parseFloatAny(res[0].Value[1])
		return int64(f), nil
	}
	if err := v.OS.Do(ctx, http.MethodPost, "/"+docIndex(sig)+"/_refresh?ignore_unavailable=true&allow_no_indices=true", nil, nil); err != nil {
		return 0, err
	}
	var out struct {
		Count int64 `json:"count"`
	}
	body := map[string]any{"query": map[string]any{"term": map[string]any{"loadgen.run_id": v.RunID}}}
	err := v.OS.Do(ctx, http.MethodPost, "/"+docIndex(sig)+"/_count?ignore_unavailable=true&allow_no_indices=true", body, &out)
	return out.Count, err
}

// WaitDrained polls counts until every signal reaches its acknowledged count,
// counts stop changing for stableFor, or timeout passes. It returns how long
// it waited.
func (v *Verifier) WaitDrained(ctx context.Context, sigs []string, stableFor, timeout time.Duration) time.Duration {
	start := time.Now()
	last := map[string]int64{}
	lastChange := time.Now()
	for time.Since(start) < timeout && ctx.Err() == nil {
		done := true
		for _, s := range sigs {
			n, err := v.Count(ctx, s)
			if err != nil {
				done = false
				continue
			}
			if n != last[s] {
				last[s] = n
				lastChange = time.Now()
			}
			if n < v.Ledger.Acked(s) {
				done = false
			}
		}
		if done {
			return time.Since(start)
		}
		if time.Since(lastChange) > stableFor {
			return time.Since(start)
		}
		time.Sleep(time.Second)
	}
	return time.Since(start)
}

const window = 5000

// VerifyDocs scans every stored log or span of the run in sequence-number
// windows and compares it with the ledger: exact counts of missing,
// duplicated and unexpected seqs.
func (v *Verifier) VerifyDocs(ctx context.Context, sig string) (SignalResult, error) {
	l := v.Ledger
	l.mu.Lock()
	acked := l.acked[sig]
	maxSeq := l.maxSeq[sig]
	l.mu.Unlock()

	res := SignalResult{Emitted: maxSeq, Acked: l.Acked(sig), Failed: l.Failed(sig)}
	type part struct {
		distinct, dups, unacked int64
		missing                 []int64
		err                     error
	}
	nwin := int((maxSeq + window - 1) / window)
	parts := make([]part, nwin)
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for w := 0; w < nwin; w++ {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			lo := int64(w) * window
			hi := min(lo+window, maxSeq)
			counts, err := v.seqCounts(ctx, sig, lo, hi)
			if err != nil {
				parts[w].err = err
				return
			}
			for s := lo; s < hi; s++ {
				c := counts[s-lo]
				switch {
				case acked.Has(s) && c == 0:
					parts[w].missing = append(parts[w].missing, s)
				case acked.Has(s):
					parts[w].distinct++
					parts[w].dups += int64(c - 1)
				case c > 0:
					parts[w].unacked++
					parts[w].dups += int64(c - 1)
				}
			}
		}()
	}
	wg.Wait()
	for _, p := range parts {
		if p.err != nil {
			return res, p.err
		}
		res.StoredDistinct += p.distinct
		res.Duplicates += p.dups
		res.StoredUnacked += p.unacked
		res.Missing += int64(len(p.missing))
		for _, m := range p.missing {
			if len(res.MissingSample) < 20 {
				res.MissingSample = append(res.MissingSample, fmt.Sprint(m))
			}
		}
	}
	return res, nil
}

// seqCounts returns, for each seq in [lo, hi), how many documents carry it.
func (v *Verifier) seqCounts(ctx context.Context, sig string, lo, hi int64) ([]int, error) {
	body := map[string]any{
		"size":             2 * window,
		"_source":          false,
		"docvalue_fields":  []string{"loadgen.seq"},
		"track_total_hits": true,
		"sort":             []any{map[string]any{"loadgen.seq": "asc"}},
		"query": map[string]any{"bool": map[string]any{"filter": []any{
			map[string]any{"term": map[string]any{"loadgen.run_id": v.RunID}},
			map[string]any{"range": map[string]any{"loadgen.seq": map[string]any{"gte": lo, "lt": hi}}},
		}}},
	}
	var out struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
			Hits []struct {
				Fields map[string][]json.Number `json:"fields"`
			} `json:"hits"`
		} `json:"hits"`
	}
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if err = v.OS.Do(ctx, http.MethodPost, "/"+docIndex(sig)+"/_search?ignore_unavailable=true&allow_no_indices=true", body, &out); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		return nil, err
	}
	if out.Hits.Total.Value > len(out.Hits.Hits) {
		return nil, fmt.Errorf("window [%d,%d) has %d docs, more than one page; too many duplicates to verify", lo, hi, out.Hits.Total.Value)
	}
	counts := make([]int, hi-lo)
	for _, h := range out.Hits.Hits {
		if vals := h.Fields["loadgen.seq"]; len(vals) > 0 {
			if s, err := vals[0].Int64(); err == nil && s >= lo && s < hi {
				counts[s-lo]++
			}
		}
	}
	return counts, nil
}

// VerifyMetrics reads every raw sample of the run's loadgen_seq series in
// 15-second windows and checks that each series holds each acknowledged seq
// exactly once.
func (v *Verifier) VerifyMetrics(ctx context.Context) (SignalResult, error) {
	l := v.Ledger
	l.mu.Lock()
	first, last := l.firstMs, l.lastMs
	expected := map[int]*Bitset{}
	for id, b := range l.series {
		expected[id] = b
	}
	l.mu.Unlock()
	res := SignalResult{Acked: l.Acked(Metrics), Failed: l.Failed(Metrics)}
	res.Emitted = res.Acked + res.Failed
	if first == 0 {
		return res, nil
	}
	seen := map[int]map[int64]int{}
	step := 15 * time.Second
	q := fmt.Sprintf(`loadgen_seq{loadgen_run_id=%q}[15s]`, v.RunID)
	for t := time.UnixMilli(first - 1000).Add(step); ; t = t.Add(step) {
		samples, err := v.Prom.query(ctx, q, t)
		if err != nil {
			return res, err
		}
		for _, s := range samples {
			id, ok := seriesNum(s.Metric["loadgen_series"])
			if !ok {
				continue
			}
			m := seen[id]
			if m == nil {
				m = map[int64]int{}
				seen[id] = m
			}
			for _, pair := range s.Values {
				if f, ok := parseFloatAny(pair[1]); ok {
					m[int64(f)]++
				}
			}
		}
		if t.UnixMilli() > last+1000 {
			break
		}
	}
	for id, exp := range expected {
		m := seen[id]
		for seq := int64(0); seq < exp.Len(); seq++ {
			if !exp.Has(seq) {
				continue
			}
			switch c := m[seq]; {
			case c == 0:
				res.Missing++
				if len(res.MissingSample) < 20 {
					res.MissingSample = append(res.MissingSample, fmt.Sprintf("s%04d/%d", id, seq))
				}
			default:
				res.StoredDistinct++
				res.Duplicates += int64(c - 1)
			}
		}
		for seq, c := range m {
			if !exp.Has(seq) {
				res.StoredUnacked++
				res.Duplicates += int64(c - 1)
			}
		}
	}
	return res, nil
}

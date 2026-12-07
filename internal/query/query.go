// Package query answers correlation queries: for a service and time window,
// or for a trace ID, it returns traces, logs and metric series in one
// response, using the field and label names from docs/conventions.md.
package query

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ArianKhademi/signalyard/internal/conventions"
	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
)

// Limits bounds a response.
type Limits struct {
	Traces int `json:"traces"`
	Spans  int `json:"spans"`
	Logs   int `json:"logs"`
	Series int `json:"series"`
}

// DefaultLimits are used when a request does not set limits.
var DefaultLimits = Limits{Traces: 20, Spans: 1000, Logs: 200, Series: 50}

// Echo of the request.
type Echo struct {
	ServiceName string    `json:"service.name,omitempty"`
	TraceID     string    `json:"trace_id,omitempty"`
	Start       time.Time `json:"start"`
	End         time.Time `json:"end"`
	Limits      Limits    `json:"limits"`
}

// Trace groups the spans of one trace.
type Trace struct {
	TraceID  string            `json:"trace_id"`
	Services []string          `json:"services"`
	Spans    []json.RawMessage `json:"spans"`
}

// Response is the correlation result.
type Response struct {
	Query     Echo              `json:"query"`
	Traces    []Trace           `json:"traces"`
	Logs      []json.RawMessage `json:"logs"`
	Metrics   []MetricSeries    `json:"metrics"`
	Truncated []string          `json:"truncated"`
	Partial   bool              `json:"partial"`
	Warnings  []string          `json:"warnings"`
}

// Service runs correlation queries.
type Service struct {
	OS   *opensearch.Client
	Prom *PromClient
}

var traceIDRe = regexp.MustCompile(`^[0-9a-f]{32}$`)

// ValidTraceID reports whether id is 32 lowercase hex characters.
func ValidTraceID(id string) bool { return traceIDRe.MatchString(id) }

type collector struct {
	mu   sync.Mutex
	resp *Response
	fail int
}

func (c *collector) warn(backend string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resp.Partial = true
	c.fail++
	c.resp.Warnings = append(c.resp.Warnings, fmt.Sprintf("%s: %v", backend, err))
}

func (c *collector) truncated(what string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resp.Truncated = append(c.resp.Truncated, what)
}

func newResponse(e Echo) *Response {
	return &Response{Query: e, Traces: []Trace{}, Logs: []json.RawMessage{}, Metrics: []MetricSeries{}, Truncated: []string{}, Warnings: []string{}}
}

// ErrAllBackendsFailed is returned when nothing could be queried.
var ErrAllBackendsFailed = fmt.Errorf("all backends failed")

// ByService returns traces that include spans of service in [start, end],
// that service's logs, and its metric series.
func (s *Service) ByService(ctx context.Context, service string, start, end time.Time, lim Limits) (*Response, error) {
	c := &collector{resp: newResponse(Echo{ServiceName: service, Start: start, End: end, Limits: lim})}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		ids, err := s.recentTraceIDs(ctx, service, start, end, lim.Traces)
		if err != nil {
			c.warn("opensearch spans", err)
			return
		}
		traces, trunc, err := s.spansFor(ctx, ids, lim.Spans)
		if err != nil {
			c.warn("opensearch spans", err)
			return
		}
		if trunc {
			c.truncated("spans")
		}
		c.mu.Lock()
		c.resp.Traces = traces
		c.mu.Unlock()
	}()
	go func() {
		defer wg.Done()
		logs, trunc, err := s.logs(ctx, termQ(conventions.AttrServiceName, service), start, end, lim.Logs)
		if err != nil {
			c.warn("opensearch logs", err)
			return
		}
		if trunc {
			c.truncated("logs")
		}
		c.mu.Lock()
		c.resp.Logs = logs
		c.mu.Unlock()
	}()
	go func() {
		defer wg.Done()
		s.metrics(ctx, c, []string{service}, start, end, lim.Series)
	}()
	wg.Wait()
	if c.fail == 3 {
		return c.resp, ErrAllBackendsFailed
	}
	return c.resp, nil
}

// ByTrace returns all spans of a trace, logs carrying that trace_id, and the
// metric series of every service in the trace over the trace's time span
// padded by pad on each side.
func (s *Service) ByTrace(ctx context.Context, traceID string, pad time.Duration, lim Limits) (*Response, error) {
	c := &collector{resp: newResponse(Echo{TraceID: traceID, Limits: lim})}
	var wg sync.WaitGroup
	var logs []json.RawMessage
	var logErr error
	var logTrunc bool
	wg.Add(1)
	go func() {
		defer wg.Done()
		logs, logTrunc, logErr = s.logs(ctx, termQ("trace_id", traceID), time.Time{}, time.Time{}, lim.Logs)
	}()
	traces, spanTrunc, spanErr := s.spansFor(ctx, []string{traceID}, lim.Spans)
	wg.Wait()

	if logErr != nil {
		c.warn("opensearch logs", logErr)
	} else {
		c.resp.Logs = logs
		if logTrunc {
			c.truncated("logs")
		}
	}
	if spanErr != nil {
		c.warn("opensearch spans", spanErr)
	} else {
		c.resp.Traces = traces
		if spanTrunc {
			c.truncated("spans")
		}
	}
	// The window and service list come from the spans (or, failing that, the
	// logs) of the trace.
	services, start, end := spanBounds(traces)
	if len(services) == 0 {
		services, start, end = logBounds(logs)
	}
	if len(services) > 0 {
		c.resp.Query.Start, c.resp.Query.End = start.Add(-pad), end.Add(pad)
		s.metrics(ctx, c, services, c.resp.Query.Start, c.resp.Query.End, lim.Series)
	}
	if spanErr != nil && logErr != nil {
		return c.resp, ErrAllBackendsFailed
	}
	return c.resp, nil
}

func (s *Service) metrics(ctx context.Context, c *collector, services []string, start, end time.Time, limit int) {
	var sel string
	if len(services) == 1 {
		sel = fmt.Sprintf(`{%s=%s}`, conventions.LabelServiceName, promString(services[0]))
	} else {
		quoted := make([]string, len(services))
		for i, svc := range services {
			quoted[i] = regexp.QuoteMeta(svc)
		}
		sel = fmt.Sprintf(`{%s=~%s}`, conventions.LabelServiceName, promString(strings.Join(quoted, "|")))
	}
	series, trunc, err := s.Prom.QueryRange(ctx, sel, start, end, Step(start, end), limit)
	if err != nil {
		c.warn("prometheus", err)
		return
	}
	if trunc {
		c.truncated("metrics")
	}
	c.mu.Lock()
	c.resp.Metrics = series
	c.mu.Unlock()
}

// Step picks a range-query step giving about 240 points, at least 1s.
func Step(start, end time.Time) time.Duration {
	st := end.Sub(start) / 240
	if st < time.Second {
		return time.Second
	}
	return st.Truncate(time.Second)
}

func termQ(field, value string) map[string]any {
	return map[string]any{"term": map[string]any{field: value}}
}

func rangeQ(start, end time.Time) map[string]any {
	return map[string]any{"range": map[string]any{"@timestamp": map[string]any{
		"gte": start.UTC().Format(time.RFC3339Nano), "lte": end.UTC().Format(time.RFC3339Nano),
	}}}
}

type hits struct {
	Hits struct {
		Total struct {
			Value    int    `json:"value"`
			Relation string `json:"relation"`
		} `json:"total"`
		Hits []struct {
			Source json.RawMessage `json:"_source"`
		} `json:"hits"`
	} `json:"hits"`
	Aggregations struct {
		Traces struct {
			Buckets []struct {
				Key string `json:"key"`
			} `json:"buckets"`
		} `json:"traces"`
	} `json:"aggregations"`
}

func (s *Service) search(ctx context.Context, index string, body map[string]any, out *hits) error {
	path := "/" + index + "/_search?ignore_unavailable=true&allow_no_indices=true"
	return s.OS.Do(ctx, http.MethodPost, path, body, out)
}

// recentTraceIDs returns the IDs of the traces with the most recent spans
// from service in the window.
func (s *Service) recentTraceIDs(ctx context.Context, service string, start, end time.Time, n int) ([]string, error) {
	body := map[string]any{
		"size":  0,
		"query": map[string]any{"bool": map[string]any{"filter": []any{termQ(conventions.AttrServiceName, service), rangeQ(start, end)}}},
		"aggs": map[string]any{"traces": map[string]any{
			"terms": map[string]any{"field": "trace_id", "size": n, "order": map[string]any{"latest": "desc"}},
			"aggs":  map[string]any{"latest": map[string]any{"max": map[string]any{"field": "@timestamp"}}},
		}},
	}
	var h hits
	if err := s.search(ctx, "spans-*", body, &h); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(h.Aggregations.Traces.Buckets))
	for _, b := range h.Aggregations.Traces.Buckets {
		ids = append(ids, b.Key)
	}
	return ids, nil
}

type spanHead struct {
	TraceID     string `json:"trace_id"`
	ServiceName string `json:"service.name"`
	Timestamp   string `json:"@timestamp"`
	End         string `json:"end_timestamp"`
}

// spansFor fetches every span of the given traces (up to limit spans).
func (s *Service) spansFor(ctx context.Context, traceIDs []string, limit int) ([]Trace, bool, error) {
	if len(traceIDs) == 0 {
		return []Trace{}, false, nil
	}
	body := map[string]any{
		"size":             limit,
		"track_total_hits": true,
		"query":            map[string]any{"terms": map[string]any{"trace_id": traceIDs}},
		"sort":             []any{map[string]any{"@timestamp": "asc"}},
	}
	var h hits
	if err := s.search(ctx, "spans-*", body, &h); err != nil {
		return nil, false, err
	}
	byID := map[string]*Trace{}
	svcSeen := map[string]map[string]bool{}
	for _, hit := range h.Hits.Hits {
		var sh spanHead
		if err := json.Unmarshal(hit.Source, &sh); err != nil {
			continue
		}
		t := byID[sh.TraceID]
		if t == nil {
			t = &Trace{TraceID: sh.TraceID, Services: []string{}}
			byID[sh.TraceID] = t
			svcSeen[sh.TraceID] = map[string]bool{}
		}
		t.Spans = append(t.Spans, hit.Source)
		if sh.ServiceName != "" && !svcSeen[sh.TraceID][sh.ServiceName] {
			svcSeen[sh.TraceID][sh.ServiceName] = true
			t.Services = append(t.Services, sh.ServiceName)
		}
	}
	out := make([]Trace, 0, len(traceIDs))
	for _, id := range traceIDs { // keep the requested (most recent first) order
		if t := byID[id]; t != nil {
			sort.Strings(t.Services)
			out = append(out, *t)
		}
	}
	return out, h.Hits.Total.Value > len(h.Hits.Hits), nil
}

func (s *Service) logs(ctx context.Context, filter map[string]any, start, end time.Time, limit int) ([]json.RawMessage, bool, error) {
	filters := []any{filter}
	if !start.IsZero() {
		filters = append(filters, rangeQ(start, end))
	}
	body := map[string]any{
		"size":             limit,
		"track_total_hits": true,
		"query":            map[string]any{"bool": map[string]any{"filter": filters}},
		"sort":             []any{map[string]any{"@timestamp": "desc"}},
	}
	var h hits
	if err := s.search(ctx, "logs-*", body, &h); err != nil {
		return nil, false, err
	}
	out := make([]json.RawMessage, 0, len(h.Hits.Hits))
	for _, hit := range h.Hits.Hits {
		out = append(out, hit.Source)
	}
	return out, h.Hits.Total.Value > len(out), nil
}

func spanBounds(traces []Trace) ([]string, time.Time, time.Time) {
	var svcs []string
	seen := map[string]bool{}
	var start, end time.Time
	for _, t := range traces {
		for _, raw := range t.Spans {
			var sh spanHead
			if json.Unmarshal(raw, &sh) != nil {
				continue
			}
			if sh.ServiceName != "" && !seen[sh.ServiceName] {
				seen[sh.ServiceName] = true
				svcs = append(svcs, sh.ServiceName)
			}
			if ts, err := time.Parse(time.RFC3339Nano, sh.Timestamp); err == nil && (start.IsZero() || ts.Before(start)) {
				start = ts
			}
			if te, err := time.Parse(time.RFC3339Nano, sh.End); err == nil && te.After(end) {
				end = te
			}
		}
	}
	sort.Strings(svcs)
	return svcs, start, end
}

func logBounds(logs []json.RawMessage) ([]string, time.Time, time.Time) {
	var svcs []string
	seen := map[string]bool{}
	var start, end time.Time
	for _, raw := range logs {
		var sh spanHead
		if json.Unmarshal(raw, &sh) != nil {
			continue
		}
		if sh.ServiceName != "" && !seen[sh.ServiceName] {
			seen[sh.ServiceName] = true
			svcs = append(svcs, sh.ServiceName)
		}
		if ts, err := time.Parse(time.RFC3339Nano, sh.Timestamp); err == nil {
			if start.IsZero() || ts.Before(start) {
				start = ts
			}
			if ts.After(end) {
				end = ts
			}
		}
	}
	sort.Strings(svcs)
	return svcs, start, end
}

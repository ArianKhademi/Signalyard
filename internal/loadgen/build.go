// Package loadgen generates OTLP load with sequence numbers and emit
// timestamps, measures emit-to-queryable latency with probes, and verifies
// loss and duplicates after the run.
package loadgen

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/ArianKhademi/signalyard/internal/conventions"
	"github.com/ArianKhademi/signalyard/internal/decode"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// MetricName is the gauge the generator emits; its value is the per-series
// sequence number.
const MetricName = "loadgen.seq"

// Services simulated by the generator. A trace touches all of them in order.
var Services = []string{"frontend", "checkout", "payments", "inventory"}

func strKV(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func intKV(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}}
}

func (g *Generator) resource(service string, extra ...*commonpb.KeyValue) *resourcepb.Resource {
	attrs := []*commonpb.KeyValue{
		strKV(conventions.AttrServiceName, service),
		strKV(conventions.AttrServiceVersion, "1.0.0"),
		strKV(conventions.AttrDeploymentEnvironment, g.cfg.Environment),
		strKV(conventions.AttrStage, conventions.StageLoadgen),
	}
	return &resourcepb.Resource{Attributes: append(attrs, extra...)}
}

// traceID derives a trace ID from the run and the trace's first span seq, so
// a rebuilt request is identical (not needed for retries, which resend the
// same bytes, but it keeps runs reproducible).
func traceID(run string, seq int64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(seq))
	h := sha256.Sum256(append([]byte("t"+run), b[:]...))
	return h[:16]
}

func spanID(run string, seq int64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(seq))
	h := sha256.Sum256(append([]byte("s"+run), b[:]...))
	return h[:8]
}

// buildLogs returns n log records with seqs [first, first+n). Every other log
// carries the trace context of a span with the same seq range, so the query
// API's trace view has logs to correlate.
func (g *Generator) buildLogs(first int64, n int, now time.Time) *collogspb.ExportLogsServiceRequest {
	per := map[string][]*logspb.LogRecord{}
	ts := uint64(now.UnixNano())
	for i := 0; i < n; i++ {
		seq := first + int64(i)
		svc := Services[seq%int64(len(Services))]
		rec := &logspb.LogRecord{
			TimeUnixNano:         ts,
			ObservedTimeUnixNano: ts,
			SeverityNumber:       logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
			SeverityText:         "INFO",
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{
				StringValue: fmt.Sprintf("order %d processed by %s in %dms", seq, svc, seq%250),
			}},
			Attributes: []*commonpb.KeyValue{
				strKV(decode.AttrLoadgenRunID, g.cfg.RunID),
				intKV(decode.AttrLoadgenSeq, seq),
				strKV("http.route", "/api/orders"),
			},
		}
		if seq%10 == 0 {
			rec.SeverityNumber, rec.SeverityText = logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "ERROR"
		}
		if seq%2 == 0 {
			rec.TraceId = traceID(g.cfg.RunID, seq-seq%int64(len(Services)))
			rec.SpanId = spanID(g.cfg.RunID, seq)
		}
		per[svc] = append(per[svc], rec)
	}
	req := &collogspb.ExportLogsServiceRequest{}
	for _, svc := range Services {
		if recs := per[svc]; len(recs) > 0 {
			req.ResourceLogs = append(req.ResourceLogs, &logspb.ResourceLogs{
				Resource: g.resource(svc),
				ScopeLogs: []*logspb.ScopeLogs{{
					Scope:      &commonpb.InstrumentationScope{Name: "signalyard/loadgen"},
					LogRecords: recs,
				}},
			})
		}
	}
	return req
}

// buildSpans returns n spans with seqs [first, first+n). Spans are grouped
// into traces of len(Services) spans: seq k belongs to the trace started by
// seq k - k%len(Services), and its service is Services[k%len(Services)], a
// child of the previous span in the chain.
func (g *Generator) buildSpans(first int64, n int, now time.Time) *coltracepb.ExportTraceServiceRequest {
	per := map[string][]*tracepb.Span{}
	end := uint64(now.UnixNano())
	nsvc := int64(len(Services))
	for i := 0; i < n; i++ {
		seq := first + int64(i)
		depth := seq % nsvc
		root := seq - depth
		dur := uint64((nsvc-depth)*20+seq%7) * uint64(time.Millisecond)
		sp := &tracepb.Span{
			TraceId:           traceID(g.cfg.RunID, root),
			SpanId:            spanID(g.cfg.RunID, seq),
			Name:              "POST /api/orders",
			Kind:              tracepb.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: end - dur,
			EndTimeUnixNano:   end,
			Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
			Attributes: []*commonpb.KeyValue{
				strKV(decode.AttrLoadgenRunID, g.cfg.RunID),
				intKV(decode.AttrLoadgenSeq, seq),
			},
		}
		if depth > 0 {
			sp.ParentSpanId = spanID(g.cfg.RunID, seq-1)
			sp.Name = "rpc " + Services[depth]
		}
		if seq%50 == 0 {
			sp.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "upstream timeout"}
		}
		svc := Services[depth]
		per[svc] = append(per[svc], sp)
	}
	req := &coltracepb.ExportTraceServiceRequest{}
	for _, svc := range Services {
		if spans := per[svc]; len(spans) > 0 {
			req.ResourceSpans = append(req.ResourceSpans, &tracepb.ResourceSpans{
				Resource: g.resource(svc),
				ScopeSpans: []*tracepb.ScopeSpans{{
					Scope: &commonpb.InstrumentationScope{Name: "signalyard/loadgen"},
					Spans: spans,
				}},
			})
		}
	}
	return req
}

// seriesState is one metric series owned by one worker.
type seriesState struct {
	id     int
	next   int64 // next per-series seq (the gauge value)
	lastMs int64
}

// metricPoint is a generated sample, kept for probing.
type metricPoint struct {
	series int
	seq    int64
	tsMs   int64
}

// buildMetrics emits exactly n points spread over the worker's series. Each
// series is its own resource (service.instance.id) so the Collector keeps it
// on one Kafka partition. Timestamps are strictly increasing per series.
func (g *Generator) buildMetrics(series []*seriesState, n int, now time.Time) (*colmetricspb.ExportMetricsServiceRequest, []metricPoint) {
	nowMs := now.UnixMilli()
	req := &colmetricspb.ExportMetricsServiceRequest{}
	var pts []metricPoint
	for i, s := range series {
		per := n / len(series)
		if i < n%len(series) {
			per++
		}
		if per == 0 {
			continue
		}
		dps := make([]*metricspb.NumberDataPoint, 0, per)
		for i := 0; i < per; i++ {
			ts := max(nowMs, s.lastMs+1)
			s.lastMs = ts
			seq := s.next
			s.next++
			dps = append(dps, &metricspb.NumberDataPoint{
				TimeUnixNano: uint64(ts) * uint64(time.Millisecond),
				Value:        &metricspb.NumberDataPoint_AsInt{AsInt: seq},
				Attributes: []*commonpb.KeyValue{
					strKV(decode.AttrLoadgenRunID, g.cfg.RunID),
					strKV(decode.AttrLoadgenSeries, fmt.Sprintf("s%04d", s.id)),
				},
			})
			pts = append(pts, metricPoint{series: s.id, seq: seq, tsMs: ts})
		}
		svc := Services[s.id%len(Services)]
		req.ResourceMetrics = append(req.ResourceMetrics, &metricspb.ResourceMetrics{
			Resource: g.resource(svc, strKV("service.instance.id", fmt.Sprintf("%s-s%04d", g.cfg.RunID, s.id))),
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Scope: &commonpb.InstrumentationScope{Name: "signalyard/loadgen"},
				Metrics: []*metricspb.Metric{{
					Name: MetricName,
					Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: dps}},
				}},
			}},
		})
	}
	return req, pts
}

package decode

import (
	"encoding/json"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func kvs(pairs ...string) []*commonpb.KeyValue {
	var out []*commonpb.KeyValue
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, &commonpb.KeyValue{Key: pairs[i], Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: pairs[i+1]}}})
	}
	return out
}

func intKV(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}}
}

var testResource = &resourcepb.Resource{Attributes: kvs(
	"service.name", "checkout",
	"service.version", "1.2.3",
	"deployment.environment", "test",
	"k8s.namespace.name", "shop",
	"k8s.pod.name", "checkout-abc",
	"k8s.container.name", "app",
	"app.stage", "loadgen",
	"host.name", "node-1",
)}

var t0 = time.Date(2026, 12, 7, 23, 59, 59, 123456789, time.UTC)

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func logsPayload(t *testing.T, recs ...*logspb.LogRecord) []byte {
	return mustMarshal(t, &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  testResource,
		ScopeLogs: []*logspb.ScopeLogs{{Scope: &commonpb.InstrumentationScope{Name: "s", Version: "v"}, LogRecords: recs}},
	}}})
}

func TestLogsDocument(t *testing.T) {
	rec := &logspb.LogRecord{
		TimeUnixNano:   uint64(t0.UnixNano()),
		SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_WARN,
		Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "disk <90%> & rising"}},
		TraceId:        []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanId:         []byte{1, 2, 3, 4, 5, 6, 7, 8},
		Attributes:     append(kvs("loadgen.run_id", "r1", "http.route", "/pay"), intKV("loadgen.seq", 42)),
	}
	docs, err := Logs(logsPayload(t, rec), time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 {
		t.Fatalf("got %d docs", len(docs))
	}
	d := docs[0]
	if d.Index != "logs-2026.12.07" {
		t.Errorf("index = %s", d.Index)
	}
	var m map[string]any
	if err := json.Unmarshal(d.Source, &m); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"@timestamp":             "2026-12-07T23:59:59.123456789Z",
		"severity_text":          "WARN",
		"body":                   "disk <90%> & rising",
		"trace_id":               "0102030405060708090a0b0c0d0e0f10",
		"span_id":                "0102030405060708",
		"service.name":           "checkout",
		"service.version":        "1.2.3",
		"deployment.environment": "test",
		"k8s.namespace.name":     "shop",
		"k8s.pod.name":           "checkout-abc",
		"k8s.container.name":     "app",
		"app.stage":              "loadgen",
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
	if lg := m["loadgen"].(map[string]any); lg["run_id"] != "r1" || lg["seq"] != float64(42) {
		t.Errorf("loadgen = %v", lg)
	}
	if res := m["resource"].(map[string]any); res["host.name"] != "node-1" {
		t.Errorf("resource map lost host.name: %v", res)
	}
}

func TestLogsRedeliveryGivesSameIDs(t *testing.T) {
	recs := []*logspb.LogRecord{
		{TimeUnixNano: 1e18, Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "a"}}},
		{TimeUnixNano: 1e18, Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "b"}}},
	}
	p := logsPayload(t, recs...)
	a, _ := Logs(p, time.Time{})
	b, _ := Logs(p, time.Time{})
	if len(a) != 2 || a[0].ID != b[0].ID || a[1].ID != b[1].ID {
		t.Fatalf("IDs differ across redelivery: %v %v", a, b)
	}
	if a[0].ID == a[1].ID {
		t.Fatal("distinct records share an ID")
	}
}

func TestLogsFallbackTimeAndNonStringBody(t *testing.T) {
	rec := &logspb.LogRecord{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: kvs("k", "v")}}}}
	fb := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	docs, err := Logs(logsPayload(t, rec), fb)
	if err != nil {
		t.Fatal(err)
	}
	if docs[0].Index != "logs-2026.01.02" || !docs[0].EventTime.Equal(fb) {
		t.Fatalf("fallback not used: %s %s", docs[0].Index, docs[0].EventTime)
	}
	var m map[string]any
	_ = json.Unmarshal(docs[0].Source, &m)
	if m["body"] != `{"k":"v"}` {
		t.Fatalf("body = %v", m["body"])
	}
	if m["trace_id"] != "" {
		t.Fatalf("trace_id = %v", m["trace_id"])
	}
}

func TestLogsRejectsGarbage(t *testing.T) {
	if _, err := Logs([]byte{0xff, 0xff, 0xff}, time.Time{}); err == nil {
		t.Fatal("want error")
	}
}

func TestSpans(t *testing.T) {
	sp := &tracepb.Span{
		TraceId:           []byte{0xaa, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		SpanId:            []byte{0xbb, 1, 2, 3, 4, 5, 6, 7},
		ParentSpanId:      []byte{0xcc, 1, 2, 3, 4, 5, 6, 7},
		Name:              "POST /pay",
		Kind:              tracepb.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: uint64(t0.UnixNano()),
		EndTimeUnixNano:   uint64(t0.Add(250 * time.Millisecond).UnixNano()),
		Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "boom"},
		Attributes:        append(kvs("loadgen.run_id", "r1"), intKV("loadgen.seq", 7)),
	}
	noID := &tracepb.Span{Name: "invalid"}
	p := mustMarshal(t, &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource:   testResource,
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{sp, noID}}},
	}}})
	docs, err := Spans(p, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 {
		t.Fatalf("want 1 doc (invalid span skipped), got %d", len(docs))
	}
	d := docs[0]
	if d.ID != "aa0102030405060708090a0b0c0d0e0fbb01020304050607" {
		t.Errorf("ID = %s", d.ID)
	}
	if d.Index != "spans-2026.12.07" {
		t.Errorf("index = %s", d.Index)
	}
	var m map[string]any
	_ = json.Unmarshal(d.Source, &m)
	if m["kind"] != "server" || m["status_code"] != "error" || m["duration_ns"] != float64(250e6) || m["service.name"] != "checkout" {
		t.Errorf("unexpected doc: %s", d.Source)
	}
	if m["parent_span_id"] != "cc01020304050607" {
		t.Errorf("parent_span_id = %v", m["parent_span_id"])
	}
}

func gauge(name string, ts uint64, v float64, attrs ...string) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
		TimeUnixNano: ts, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: v}, Attributes: kvs(attrs...),
	}}}}}
}

func metricsPayload(t *testing.T, ms ...*metricspb.Metric) []byte {
	return mustMarshal(t, &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: testResource, ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: ms}},
	}}})
}

func labelMap(ls []Label) map[string]string {
	m := map[string]string{}
	for _, l := range ls {
		m[l.Name] = l.Value
	}
	return m
}

func TestMetricsGaugeLabels(t *testing.T) {
	// Second point arrives first in the payload; output must be time-sorted.
	m := gauge("queue.depth", 2e15, 9, "http.route", "/pay", "service_name", "spoofed")
	m.GetGauge().DataPoints = append(m.GetGauge().DataPoints, &metricspb.NumberDataPoint{
		TimeUnixNano: 1e15, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 3}, Attributes: kvs("http.route", "/pay", "service_name", "spoofed"),
	})
	res, err := Metrics(metricsPayload(t, m))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Series) != 1 || res.Points != 2 {
		t.Fatalf("series=%d points=%d", len(res.Series), res.Points)
	}
	s := res.Series[0]
	lm := labelMap(s.Labels)
	want := map[string]string{
		"__name__": "queue_depth", "http_route": "/pay",
		"service_name": "checkout", "service_version": "1.2.3", "deployment_environment": "test",
		"k8s_namespace": "shop", "k8s_pod": "checkout-abc", "k8s_container": "app", "app_stage": "loadgen",
	}
	for k, v := range want {
		if lm[k] != v {
			t.Errorf("label %s = %q, want %q", k, lm[k], v)
		}
	}
	if _, ok := lm["host_name"]; ok {
		t.Error("non-convention resource attribute became a label")
	}
	if len(lm) != len(want) {
		t.Errorf("labels = %v", lm)
	}
	for i := 1; i < len(s.Labels); i++ {
		if s.Labels[i-1].Name >= s.Labels[i].Name {
			t.Fatalf("labels not sorted: %v", s.Labels)
		}
	}
	if s.Samples[0].TimestampMs != 1e9 || s.Samples[0].Value != 3 || s.Samples[1].TimestampMs != 2e9 {
		t.Fatalf("samples = %v", s.Samples)
	}
}

func TestMetricsSumsAndDrops(t *testing.T) {
	counter := &metricspb.Metric{Name: "http.requests", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
		IsMonotonic: true, AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
		DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: 1e15, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 10}}},
	}}}
	delta := &metricspb.Metric{Name: "d", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
		AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
		DataPoints:             []*metricspb.NumberDataPoint{{TimeUnixNano: 1e15}, {TimeUnixNano: 2e15}},
	}}}
	exp := &metricspb.Metric{Name: "e", Data: &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
		DataPoints: []*metricspb.ExponentialHistogramDataPoint{{}},
	}}}
	stale := gauge("g", 1e15, 1)
	stale.GetGauge().DataPoints[0].Flags = uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK)
	res, err := Metrics(metricsPayload(t, counter, delta, exp, stale))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Series) != 1 || labelMap(res.Series[0].Labels)["__name__"] != "http_requests_total" {
		t.Fatalf("series = %+v", res.Series)
	}
	if res.Dropped[DropDeltaTemporality] != 2 || res.Dropped[DropExponentialHistogram] != 1 || res.Dropped[DropNoRecordedValue] != 1 {
		t.Fatalf("dropped = %v", res.Dropped)
	}
}

func TestMetricsHistogram(t *testing.T) {
	sum := 12.5
	h := &metricspb.Metric{Name: "latency", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
		AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
		DataPoints: []*metricspb.HistogramDataPoint{{
			TimeUnixNano: 1e15, Count: 6, Sum: &sum, ExplicitBounds: []float64{0.1, 1}, BucketCounts: []uint64{1, 2, 3},
		}},
	}}}
	res, err := Metrics(metricsPayload(t, h))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, s := range res.Series {
		lm := labelMap(s.Labels)
		got[lm["__name__"]+"{"+lm["le"]+"}"] = s.Samples[0].Value
	}
	want := map[string]float64{
		"latency_bucket{0.1}": 1, "latency_bucket{1}": 3, "latency_bucket{+Inf}": 6,
		"latency_sum{}": 12.5, "latency_count{}": 6,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v (all: %v)", k, got[k], v, got)
		}
	}
}

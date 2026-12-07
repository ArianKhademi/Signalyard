package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ArianKhademi/signalyard/internal/decode"
	"github.com/ArianKhademi/signalyard/internal/sink"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type fakeDocs struct {
	mu     sync.Mutex
	chunks [][]decode.Doc
	seen   map[string]bool
	fail   error
}

func (f *fakeDocs) Write(_ context.Context, docs []decode.Doc) (sink.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return sink.Result{}, f.fail
	}
	f.chunks = append(f.chunks, docs)
	var r sink.Result
	for _, d := range docs {
		if f.seen[d.ID] {
			r.Duplicates++
		} else {
			f.seen[d.ID] = true
			r.Written++
		}
	}
	return r, nil
}

// decodeN fakes a decoder: payload "n" yields n docs with IDs payload-i; a
// payload of "bad" fails.
func decodeN(payload []byte, _ time.Time) ([]decode.Doc, error) {
	if string(payload) == "bad" {
		return nil, errors.New("bad payload")
	}
	var out []decode.Doc
	for i := 0; i < int(payload[0]); i++ {
		out = append(out, decode.Doc{ID: string(payload) + "-" + string(rune('a'+i)), EventTime: time.Now()})
	}
	return out, nil
}

func TestDocProcessorChunksSkipsBadAndDedupes(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	w := &fakeDocs{seen: map[string]bool{}}
	p := &DocProcessor{Signal: "logs", Decode: decodeN, Writer: w, ChunkSize: 2, Concurrency: 3, Metrics: m, Log: quiet}
	recs := []*kgo.Record{{Value: []byte{3}}, {Value: []byte("bad")}, {Value: []byte{2}}}
	if err := p.Process(context.Background(), recs); err != nil {
		t.Fatal(err)
	}
	if len(w.chunks) != 3 { // 5 docs in chunks of 2
		t.Fatalf("chunks = %d", len(w.chunks))
	}
	if got := testutil.ToFloat64(m.DecodeErrors.WithLabelValues("logs")); got != 1 {
		t.Fatalf("decode errors = %v", got)
	}
	// Redelivery of the same batch: all duplicates, nothing new written.
	if err := p.Process(context.Background(), recs); err != nil {
		t.Fatal(err)
	}
	if w, d := testutil.ToFloat64(m.Written.WithLabelValues("logs")), testutil.ToFloat64(m.Duplicates.WithLabelValues("logs")); w != 5 || d != 5 {
		t.Fatalf("written=%v duplicates=%v", w, d)
	}
}

func TestDocProcessorPropagatesWriteFailure(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	w := &fakeDocs{seen: map[string]bool{}, fail: context.Canceled}
	p := &DocProcessor{Signal: "spans", Decode: decodeN, Writer: w, ChunkSize: 10, Concurrency: 1, Metrics: m, Log: quiet}
	if err := p.Process(context.Background(), []*kgo.Record{{Value: []byte{1}}}); err == nil {
		t.Fatal("a failed write must fail the batch so offsets are not committed")
	}
}

type fakeSeries struct {
	mu   sync.Mutex
	reqs [][]decode.Series
}

func (f *fakeSeries) Write(_ context.Context, s []decode.Series) (sink.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, s)
	n := 0
	for _, x := range s {
		n += len(x.Samples)
	}
	return sink.Result{Written: n}, nil
}

func gaugePayload(t *testing.T, series string, tsMs ...int64) []byte {
	var dps []*metricspb.NumberDataPoint
	for _, ts := range tsMs {
		dps = append(dps, &metricspb.NumberDataPoint{TimeUnixNano: uint64(ts) * 1e6, Value: &metricspb.NumberDataPoint_AsInt{AsInt: ts},
			Attributes: []*commonpb.KeyValue{{Key: "series", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: series}}}}})
	}
	b, err := proto.Marshal(&metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: &resourcepb.Resource{},
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
			Name: "g", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: dps}},
		}}}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestMetricsProcessorMergesAndOrdersPerSeries(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	w := &fakeSeries{}
	p := &MetricsProcessor{Writer: w, Shards: 4, Metrics: m, Log: quiet}
	recs := []*kgo.Record{
		{Value: gaugePayload(t, "a", 30, 10)},
		{Value: gaugePayload(t, "b", 5)},
		{Value: gaugePayload(t, "a", 20)},
	}
	if err := p.Process(context.Background(), recs); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, req := range w.reqs {
		for _, s := range req {
			total++
			for i := 1; i < len(s.Samples); i++ {
				if s.Samples[i].TimestampMs < s.Samples[i-1].TimestampMs {
					t.Fatalf("samples out of order: %v", s.Samples)
				}
			}
			if s.Labels[len(s.Labels)-1].Value == "a" && len(s.Samples) != 3 {
				t.Fatalf("series a split across requests or records: %v", s.Samples)
			}
		}
	}
	if total != 2 {
		t.Fatalf("want 2 merged series, got %d", total)
	}
	if got := testutil.ToFloat64(m.Written.WithLabelValues("metrics")); got != 4 {
		t.Fatalf("written = %v", got)
	}
}

func TestChunk(t *testing.T) {
	got := chunk([]int{1, 2, 3, 4, 5}, 2)
	if len(got) != 3 || len(got[2]) != 1 {
		t.Fatalf("chunk = %v", got)
	}
	// Appending to a chunk must not clobber the next one.
	got[0] = append(got[0], 99)
	if got[1][0] != 3 {
		t.Fatal("chunks share backing array capacity")
	}
}

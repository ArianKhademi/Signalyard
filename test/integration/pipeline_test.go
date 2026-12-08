//go:build integration

// Package integration runs the consumers against real Kafka, OpenSearch and
// Prometheus containers and checks the at-least-once + dedupe guarantee: a
// consumer that dies after a partial write and before committing must not
// cause loss or duplicates once another consumer takes over.
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ArianKhademi/signalyard/internal/consumer"
	"github.com/ArianKhademi/signalyard/internal/decode"
	"github.com/ArianKhademi/signalyard/internal/sink"
	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
	"github.com/ArianKhademi/signalyard/internal/sink/promrw"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	tcopensearch "github.com/testcontainers/testcontainers-go/modules/opensearch"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

const (
	kafkaImage      = "confluentinc/confluent-local:7.5.0"
	opensearchImage = "opensearchproject/opensearch:3.10.1"
	prometheusImage = "prom/prometheus:v3.16.0"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type env struct {
	brokers []string
	os      *opensearch.Client
	promURL string
}

var (
	setupOnce sync.Once
	shared    env
	setupErr  error
)

func setup(t *testing.T) env {
	t.Helper()
	setupOnce.Do(func() {
		ctx := context.Background()
		k, err := tckafka.Run(ctx, kafkaImage, tckafka.WithClusterID("signalyard-it"))
		if err != nil {
			setupErr = fmt.Errorf("kafka: %w", err)
			return
		}
		shared.brokers, setupErr = k.Brokers(ctx)
		if setupErr != nil {
			return
		}
		o, err := tcopensearch.Run(ctx, opensearchImage,
			testcontainers.WithEnv(map[string]string{"OPENSEARCH_JAVA_OPTS": "-Xms512m -Xmx512m"}))
		if err != nil {
			setupErr = fmt.Errorf("opensearch: %w", err)
			return
		}
		addr, err := o.Address(ctx)
		if err != nil {
			setupErr = err
			return
		}
		shared.os = opensearch.New(addr)
		p, err := testcontainers.Run(ctx, prometheusImage,
			testcontainers.WithExposedPorts("9090/tcp"),
			testcontainers.WithFiles(testcontainers.ContainerFile{
				Reader:            strings.NewReader("global: {scrape_interval: 1m}\nstorage: {tsdb: {out_of_order_time_window: 1h}}\n"),
				ContainerFilePath: "/etc/prometheus/prometheus.yml",
				FileMode:          0o644,
			}),
			testcontainers.WithCmd("--config.file=/etc/prometheus/prometheus.yml", "--web.enable-remote-write-receiver", "--storage.tsdb.path=/prometheus"),
			testcontainers.WithWaitStrategy(wait.ForHTTP("/-/ready").WithPort("9090/tcp")),
		)
		if err != nil {
			setupErr = fmt.Errorf("prometheus: %w", err)
			return
		}
		ep, err := p.PortEndpoint(ctx, "9090/tcp", "http")
		if err != nil {
			setupErr = err
			return
		}
		shared.promURL = ep
		// Containers are reaped by Ryuk when the test binary exits.
	})
	if setupErr != nil {
		t.Fatal(setupErr)
	}
	return shared
}

func createTopic(t *testing.T, brokers []string, topic string, partitions int32) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	resp, err := kadm.NewClient(cl).CreateTopic(context.Background(), partitions, 1, nil, topic)
	if err != nil || resp.Err != nil {
		t.Fatalf("create topic: %v %v", err, resp.Err)
	}
}

func produce(t *testing.T, brokers []string, topic string, payloads [][]byte) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var recs []*kgo.Record
	for _, p := range payloads {
		recs = append(recs, &kgo.Record{Topic: topic, Value: p})
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func logPayload(t *testing.T, runID string, first, n int) []byte {
	t.Helper()
	var recs []*logspb.LogRecord
	ts := uint64(time.Now().UnixNano())
	for i := first; i < first+n; i++ {
		recs = append(recs, &logspb.LogRecord{
			TimeUnixNano: ts,
			SeverityText: "INFO",
			Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("event %d", i)}},
			Attributes: []*commonpb.KeyValue{
				{Key: decode.AttrLoadgenRunID, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: runID}}},
				{Key: decode.AttrLoadgenSeq, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(i)}}},
			},
		})
	}
	b, err := proto.Marshal(&logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "it"}}},
		}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: recs}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// crashingDocs writes the first `allow` bulk chunks for real, then blocks
// until its context is cancelled, simulating a consumer that dies mid-batch
// after part of the batch reached storage.
type crashingDocs struct {
	inner  consumer.DocWriter
	allow  int32
	calls  atomic.Int32
	hung   chan struct{}
	signal sync.Once
}

func (c *crashingDocs) Write(ctx context.Context, docs []decode.Doc) (sink.Result, error) {
	if c.calls.Add(1) <= c.allow {
		return c.inner.Write(ctx, docs)
	}
	c.signal.Do(func() { close(c.hung) })
	<-ctx.Done()
	return sink.Result{}, ctx.Err()
}

func runConsumer(t *testing.T, cfg consumer.Config, proc consumer.Processor, m *consumer.Metrics) (cancel func(), done chan struct{}) {
	t.Helper()
	c, err := consumer.New(cfg, proc, m, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancelFn := context.WithCancel(context.Background())
	done = make(chan struct{})
	go func() { defer close(done); _ = c.Run(ctx) }()
	return cancelFn, done
}

func countRun(t *testing.T, os *opensearch.Client, index, runID string) (docs int, distinct int) {
	t.Helper()
	ctx := context.Background()
	_ = os.Do(ctx, http.MethodPost, "/"+index+"/_refresh?ignore_unavailable=true&allow_no_indices=true", nil, nil)
	var out struct {
		Hits struct {
			Total struct{ Value int } `json:"total"`
		} `json:"hits"`
		Aggregations struct {
			Distinct struct{ Value int } `json:"distinct"`
		} `json:"aggregations"`
	}
	body := map[string]any{
		"size": 0, "track_total_hits": true,
		"query": map[string]any{"term": map[string]any{"loadgen.run_id": runID}},
		"aggs":  map[string]any{"distinct": map[string]any{"cardinality": map[string]any{"field": "loadgen.seq", "precision_threshold": 40000}}},
	}
	if err := os.Do(ctx, http.MethodPost, "/"+index+"/_search?ignore_unavailable=true&allow_no_indices=true", body, &out); err != nil {
		t.Fatal(err)
	}
	return out.Hits.Total.Value, out.Aggregations.Distinct.Value
}

func TestLogsNoLossNoDuplicatesAcrossConsumerCrash(t *testing.T) {
	e := setup(t)
	topic, group, runID := "it-logs", "it-logs-group", fmt.Sprintf("it-%d", time.Now().UnixNano())
	createTopic(t, e.brokers, topic, 3)
	if err := e.os.EnsureTemplates(context.Background(), opensearch.Settings{Shards: 1, Replicas: 0, RefreshInterval: "1s"}); err != nil {
		t.Fatal(err)
	}
	const records, perRecord = 60, 100 // 6000 log records
	var payloads [][]byte
	for r := 0; r < records; r++ {
		payloads = append(payloads, logPayload(t, runID, r*perRecord, perRecord))
	}
	produce(t, e.brokers, topic, payloads)

	cfg := consumer.Config{
		Brokers: e.brokers, Group: group, Topic: topic, Signal: "logs",
		MaxPollRecords: 10, ShutdownGrace: 100 * time.Millisecond, SessionTimeout: 6 * time.Second,
	}

	// Consumer A writes a few chunks, then hangs mid-batch and is killed
	// without committing that batch.
	mA := consumer.NewMetrics(prometheus.NewRegistry())
	crash := &crashingDocs{inner: e.os, allow: 4, hung: make(chan struct{})}
	procA := &consumer.DocProcessor{Signal: "logs", Decode: decode.Logs, Writer: crash, ChunkSize: 150, Concurrency: 1, Metrics: mA, Log: quiet}
	cancelA, doneA := runConsumer(t, cfg, procA, mA)
	select {
	case <-crash.hung:
	case <-time.After(60 * time.Second):
		t.Fatal("consumer A never reached the crash point")
	}
	cancelA()
	<-doneA
	writtenByA := testutil.ToFloat64(mA.Written.WithLabelValues("logs"))
	if writtenByA == 0 || writtenByA >= records*perRecord {
		t.Fatalf("consumer A wrote %v docs; the test needs a partial write", writtenByA)
	}

	// Consumer B takes over the group and must redeliver A's uncommitted batch.
	mB := consumer.NewMetrics(prometheus.NewRegistry())
	procB := &consumer.DocProcessor{Signal: "logs", Decode: decode.Logs, Writer: e.os, ChunkSize: 500, Concurrency: 2, Metrics: mB, Log: quiet}
	cancelB, doneB := runConsumer(t, cfg, procB, mB)
	defer func() { cancelB(); <-doneB }()

	deadline := time.Now().Add(90 * time.Second)
	for {
		docs, distinct := countRun(t, e.os, "logs-*", runID)
		if docs >= records*perRecord || time.Now().After(deadline) {
			if docs != records*perRecord || distinct != records*perRecord {
				t.Fatalf("stored %d docs, %d distinct seqs; want exactly %d of each", docs, distinct, records*perRecord)
			}
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	dups := testutil.ToFloat64(mB.Duplicates.WithLabelValues("logs"))
	if dups == 0 {
		t.Fatal("consumer B saw no duplicates: the crash did not leave an uncommitted, partially written batch")
	}
	t.Logf("consumer A wrote %v docs before crashing; consumer B rejected %v redelivered docs as duplicates; %d stored exactly once", writtenByA, dups, records*perRecord)
}

func metricPayload(t *testing.T, runID string, series, first, n int, baseMs int64) []byte {
	t.Helper()
	var dps []*metricspb.NumberDataPoint
	for i := first; i < first+n; i++ {
		dps = append(dps, &metricspb.NumberDataPoint{
			TimeUnixNano: uint64(baseMs+int64(i)) * 1e6,
			Value:        &metricspb.NumberDataPoint_AsInt{AsInt: int64(i)},
			Attributes: []*commonpb.KeyValue{
				{Key: decode.AttrLoadgenRunID, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: runID}}},
				{Key: decode.AttrLoadgenSeries, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("s%04d", series)}}},
			},
		})
	}
	b, err := proto.Marshal(&metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "it"}}},
		}},
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
			Name: "loadgen.seq", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: dps}},
		}}}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type crashingSeries struct {
	inner   consumer.SeriesWriter
	allow   int32
	calls   atomic.Int32
	hung    chan struct{}
	once    sync.Once
	partial atomic.Int64 // samples stored by the half-written batch
}

// Write passes the first `allow` calls through; on the next call it writes
// the first half of the series for real and then hangs, so the batch is
// partially stored and never committed.
func (c *crashingSeries) Write(ctx context.Context, s []decode.Series) (sink.Result, error) {
	n := c.calls.Add(1)
	if n <= c.allow {
		return c.inner.Write(ctx, s)
	}
	if n == c.allow+1 {
		res, err := c.inner.Write(ctx, s[:len(s)/2])
		if err != nil {
			return sink.Result{}, err
		}
		c.partial.Store(int64(res.Written))
	}
	c.once.Do(func() { close(c.hung) })
	<-ctx.Done()
	return sink.Result{}, ctx.Err()
}

func promQuery(t *testing.T, url, q string) float64 {
	t.Helper()
	resp, err := http.Get(url + "/api/v1/query?query=" + strings.ReplaceAll(q, " ", "%20"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Data struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if len(out.Data.Result) == 0 {
		return 0
	}
	var f float64
	fmt.Sscan(out.Data.Result[0].Value[1].(string), &f)
	return f
}

func TestMetricsNoLossNoDuplicatesAcrossConsumerCrash(t *testing.T) {
	e := setup(t)
	topic, group, runID := "it-metrics", "it-metrics-group", fmt.Sprintf("it%d", time.Now().UnixNano())
	createTopic(t, e.brokers, topic, 1)
	const nseries, perRecord, recordsPerSeries = 4, 50, 10 // 2000 samples
	base := time.Now().Add(-10 * time.Minute).UnixMilli()
	var payloads [][]byte
	for r := 0; r < recordsPerSeries; r++ {
		for s := 0; s < nseries; s++ {
			payloads = append(payloads, metricPayload(t, runID, s, r*perRecord, perRecord, base))
		}
	}
	produce(t, e.brokers, topic, payloads)
	cfg := consumer.Config{Brokers: e.brokers, Group: group, Topic: topic, Signal: "metrics",
		MaxPollRecords: 8, ShutdownGrace: 100 * time.Millisecond, SessionTimeout: 6 * time.Second}

	mA := consumer.NewMetrics(prometheus.NewRegistry())
	crash := &crashingSeries{inner: promrw.New(e.promURL + "/api/v1/write"), allow: 3, hung: make(chan struct{})}
	cancelA, doneA := runConsumer(t, cfg, &consumer.MetricsProcessor{Writer: crash, Shards: 1, Metrics: mA, Log: quiet}, mA)
	select {
	case <-crash.hung:
	case <-time.After(60 * time.Second):
		t.Fatal("consumer A never reached the crash point")
	}
	cancelA()
	<-doneA

	mB := consumer.NewMetrics(prometheus.NewRegistry())
	cancelB, doneB := runConsumer(t, cfg, &consumer.MetricsProcessor{Writer: promrw.New(e.promURL + "/api/v1/write"), Shards: 2, Metrics: mB, Log: quiet}, mB)
	defer func() { cancelB(); <-doneB }()

	want := float64(nseries * perRecord * recordsPerSeries)
	q := fmt.Sprintf(`sum(count_over_time(loadgen_seq{loadgen_run_id="%s"}[1h]))`, runID)
	deadline := time.Now().Add(60 * time.Second)
	var got float64
	for time.Now().Before(deadline) {
		if got = promQuery(t, e.promURL, q); got >= want {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if got != want {
		t.Fatalf("Prometheus holds %v samples, want exactly %v", got, want)
	}
	// Every series must hold each value exactly once: values are 0..N-1, so
	// the sum is fixed.
	sum := promQuery(t, e.promURL, fmt.Sprintf(`sum(sum_over_time(loadgen_seq{loadgen_run_id="%s"}[1h]))`, runID))
	n := float64(perRecord * recordsPerSeries)
	if wantSum := nseries * n * (n - 1) / 2; sum != wantSum {
		t.Fatalf("sum of values %v, want %v", sum, wantSum)
	}
	// Consumer A's metrics do not count the half batch it wrote before
	// hanging, so B alone must have written everything A did not commit;
	// re-sent samples show up as B's writes beyond what was left.
	partial := float64(crash.partial.Load())
	resent := testutil.ToFloat64(mB.Written.WithLabelValues("metrics")) + testutil.ToFloat64(mA.Written.WithLabelValues("metrics")) + partial - want
	if partial == 0 || resent <= 0 {
		t.Fatal("no samples were re-sent; the crash did not leave an uncommitted, partially written batch")
	}
	t.Logf("consumer A stored %v samples of a batch it never committed; %v samples were re-sent by consumer B and accepted as no-ops; %v stored exactly once", partial, resent, want)
}

// gatedDocs holds every write until the gate is closed.
type gatedDocs struct {
	inner consumer.DocWriter
	gate  chan struct{}
}

func (g *gatedDocs) Write(ctx context.Context, docs []decode.Doc) (sink.Result, error) {
	select {
	case <-g.gate:
	case <-ctx.Done():
		return sink.Result{}, ctx.Err()
	}
	return g.inner.Write(ctx, docs)
}

// The lag gauge must show the committed backlog while the consumer is stuck
// on a batch (it once read the high watermark of prefetched fetches and
// showed ~0 while the group was hundreds of records behind), and go back to
// zero once everything is committed.
func TestLagGaugeShowsCommittedBacklog(t *testing.T) {
	e := setup(t)
	topic, group, runID := "it-lag", "it-lag-group", fmt.Sprintf("it-%d", time.Now().UnixNano())
	createTopic(t, e.brokers, topic, 3)
	if err := e.os.EnsureTemplates(context.Background(), opensearch.Settings{Shards: 1, Replicas: 0, RefreshInterval: "1s"}); err != nil {
		t.Fatal(err)
	}
	const records = 60
	var payloads [][]byte
	for r := 0; r < records; r++ {
		payloads = append(payloads, logPayload(t, runID, r*10, 10))
	}
	produce(t, e.brokers, topic, payloads)

	cfg := consumer.Config{Brokers: e.brokers, Group: group, Topic: topic, Signal: "logs",
		MaxPollRecords: 5, ShutdownGrace: 100 * time.Millisecond, SessionTimeout: 6 * time.Second,
		LagInterval: 300 * time.Millisecond}
	m := consumer.NewMetrics(prometheus.NewRegistry())
	gate := &gatedDocs{inner: e.os, gate: make(chan struct{})}
	proc := &consumer.DocProcessor{Signal: "logs", Decode: decode.Logs, Writer: gate, ChunkSize: 500, Concurrency: 1, Metrics: m, Log: quiet}
	cancel, done := runConsumer(t, cfg, proc, m)
	defer func() { cancel(); <-done }()

	lag := func() float64 {
		sum := 0.0
		for p := 0; p < 3; p++ {
			sum += testutil.ToFloat64(m.Lag.WithLabelValues("logs", topic, fmt.Sprint(p)))
		}
		return sum
	}
	waitFor := func(what string, cond func(float64) bool) {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for {
			v := lag()
			if cond(v) {
				t.Logf("%s: lag gauge sum %v", what, v)
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: lag gauge sum still %v", what, v)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	waitFor("stuck on the first batch", func(v float64) bool { return v == records })
	close(gate.gate)
	waitFor("after the backlog is written and committed", func(v float64) bool { return v == 0 })
}

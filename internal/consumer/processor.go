package consumer

import (
	"context"
	"hash/maphash"
	"log/slog"
	"sync"
	"time"

	"github.com/ArianKhademi/signalyard/internal/decode"
	"github.com/ArianKhademi/signalyard/internal/sink"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Processor decodes a polled batch of Kafka records and writes it to storage.
// It returns nil only when every item is stored, a known duplicate, or
// permanently dropped (and counted); only then may offsets be committed.
type Processor interface {
	Process(ctx context.Context, recs []*kgo.Record) error
}

// DocWriter writes OpenSearch documents.
type DocWriter interface {
	Write(ctx context.Context, docs []decode.Doc) (sink.Result, error)
}

// SeriesWriter writes Prometheus series.
type SeriesWriter interface {
	Write(ctx context.Context, series []decode.Series) (sink.Result, error)
}

// DecodeDocs is decode.Logs or decode.Spans.
type DecodeDocs func(payload []byte, fallback time.Time) ([]decode.Doc, error)

// DocProcessor handles logs and spans.
type DocProcessor struct {
	Signal      string
	Decode      DecodeDocs
	Writer      DocWriter
	ChunkSize   int // documents per bulk request
	Concurrency int // bulk requests in flight per batch
	Metrics     *Metrics
	Log         *slog.Logger
	Now         func() time.Time
}

func (p *DocProcessor) Process(ctx context.Context, recs []*kgo.Record) error {
	var docs []decode.Doc
	for _, r := range recs {
		d, err := p.Decode(r.Value, r.Timestamp)
		if err != nil {
			// A record that is not valid OTLP will never decode; skip it so it
			// cannot block the partition, and count it.
			p.Metrics.DecodeErrors.WithLabelValues(p.Signal).Inc()
			p.Log.Error("decode failed", "err", err, "kafka.topic", r.Topic, "kafka.partition", r.Partition, "kafka.offset", r.Offset)
			continue
		}
		docs = append(docs, d...)
	}
	p.Metrics.BatchRecords.WithLabelValues(p.Signal).Observe(float64(len(recs)))
	p.Metrics.BatchItems.WithLabelValues(p.Signal).Observe(float64(len(docs)))
	if len(docs) == 0 {
		return nil
	}
	chunks := chunk(docs, max(p.ChunkSize, 1))
	start := time.Now()
	err := runLimited(ctx, chunks, max(p.Concurrency, 1), func(ctx context.Context, c []decode.Doc) error {
		res, err := p.Writer.Write(ctx, c)
		p.record(res)
		if err != nil {
			return err
		}
		now := p.now()
		h := p.Metrics.PipelineLatency.WithLabelValues(p.Signal)
		for i := range c {
			h.Observe(now.Sub(c[i].EventTime).Seconds())
		}
		return nil
	})
	p.Metrics.WriteDuration.WithLabelValues(p.Signal).Observe(time.Since(start).Seconds())
	return err
}

func (p *DocProcessor) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *DocProcessor) record(res sink.Result) {
	recordResult(p.Metrics, p.Signal, res)
	for reason, n := range res.Dropped {
		p.Log.Warn("documents dropped", "reason", reason, "count", n)
	}
}

func recordResult(m *Metrics, signal string, res sink.Result) {
	m.Written.WithLabelValues(signal).Add(float64(res.Written))
	m.Duplicates.WithLabelValues(signal).Add(float64(res.Duplicates))
	m.Retries.WithLabelValues(signal).Add(float64(res.Retries))
	for reason, n := range res.Dropped {
		m.Dropped.WithLabelValues(signal, reason).Add(float64(n))
	}
}

// MetricsProcessor handles OTLP metrics.
type MetricsProcessor struct {
	Writer SeriesWriter
	// Shards is the number of concurrent remote-write requests per batch.
	// Series are assigned to shards by label hash, so each series' samples stay
	// in one request and in timestamp order.
	Shards  int
	Metrics *Metrics
	Log     *slog.Logger
}

const signalMetrics = "metrics"

var seed = maphash.MakeSeed()

func (p *MetricsProcessor) Process(ctx context.Context, recs []*kgo.Record) error {
	// Merge all records' series so each label set is one TimeSeries.
	idx := map[string]int{}
	var series []decode.Series
	points := 0
	for _, r := range recs {
		res, err := decode.Metrics(r.Value)
		if err != nil {
			p.Metrics.DecodeErrors.WithLabelValues(signalMetrics).Inc()
			p.Log.Error("decode failed", "err", err, "kafka.topic", r.Topic, "kafka.partition", r.Partition, "kafka.offset", r.Offset)
			continue
		}
		points += res.Points
		for reason, n := range res.Dropped {
			p.Metrics.Dropped.WithLabelValues(signalMetrics, reason).Add(float64(n))
		}
		for _, s := range res.Series {
			k := s.Key()
			if i, ok := idx[k]; ok {
				series[i].Samples = append(series[i].Samples, s.Samples...)
			} else {
				idx[k] = len(series)
				series = append(series, s)
			}
		}
	}
	samples := 0
	for i := range series {
		sortSamples(series[i].Samples)
		samples += len(series[i].Samples)
	}
	p.Metrics.BatchRecords.WithLabelValues(signalMetrics).Observe(float64(len(recs)))
	p.Metrics.BatchItems.WithLabelValues(signalMetrics).Observe(float64(samples))
	if len(series) == 0 {
		return nil
	}
	n := max(p.Shards, 1)
	shards := make([][]decode.Series, n)
	for _, s := range series {
		i := int(maphash.String(seed, s.Key()) % uint64(n))
		shards[i] = append(shards[i], s)
	}
	start := time.Now()
	err := runLimited(ctx, shards, n, func(ctx context.Context, sh []decode.Series) error {
		if len(sh) == 0 {
			return nil
		}
		res, err := p.Writer.Write(ctx, sh)
		recordResult(p.Metrics, signalMetrics, res)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			// Permanent rejection: already counted as dropped.
			p.Log.Warn("remote write rejected", "err", err)
			return nil
		}
		now := time.Now().UnixMilli()
		h := p.Metrics.PipelineLatency.WithLabelValues(signalMetrics)
		for _, s := range sh {
			for _, smp := range s.Samples {
				h.Observe(float64(now-smp.TimestampMs) / 1000)
			}
		}
		return nil
	})
	p.Metrics.WriteDuration.WithLabelValues(signalMetrics).Observe(time.Since(start).Seconds())
	return err
}

func sortSamples(s []decode.Sample) {
	for i := 1; i < len(s); i++ { // nearly sorted already: insertion sort
		for j := i; j > 0 && s[j].TimestampMs < s[j-1].TimestampMs; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func chunk[T any](xs []T, size int) [][]T {
	var out [][]T
	for len(xs) > size {
		out = append(out, xs[:size:size])
		xs = xs[size:]
	}
	if len(xs) > 0 {
		out = append(out, xs)
	}
	return out
}

// runLimited runs fn over items with at most limit in flight and returns the
// first error after all have finished.
func runLimited[T any](ctx context.Context, items []T, limit int, fn func(context.Context, T) error) error {
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	var once sync.Once
	var first error
	for _, it := range items {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			if err := fn(ctx, it); err != nil {
				once.Do(func() { first = err })
			}
		}()
	}
	wg.Wait()
	return first
}

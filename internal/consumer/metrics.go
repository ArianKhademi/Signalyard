package consumer

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are the consumer's own pipeline-health metrics. The convention
// labels (service_name, k8s_namespace, k8s_pod, app_stage, …) are attached by
// the Prometheus scrape config, not here.
type Metrics struct {
	BatchRecords    *prometheus.HistogramVec
	BatchItems      *prometheus.HistogramVec
	WriteDuration   *prometheus.HistogramVec
	PipelineLatency *prometheus.HistogramVec
	Written         *prometheus.CounterVec
	Duplicates      *prometheus.CounterVec
	Dropped         *prometheus.CounterVec
	Retries         *prometheus.CounterVec
	DecodeErrors    *prometheus.CounterVec
	CommitErrors    *prometheus.CounterVec
	FetchErrors     *prometheus.CounterVec
	Lag             *prometheus.GaugeVec
	InFlight        *prometheus.GaugeVec
}

// NewMetrics registers the consumer metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	sig := []string{"signal"}
	m := &Metrics{
		BatchRecords: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "signalyard_consumer_batch_records",
			Help:    "Kafka records per flushed batch.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}, sig),
		BatchItems: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "signalyard_consumer_batch_items",
			Help:    "Documents or samples per flushed batch (the batch size written to storage).",
			Buckets: prometheus.ExponentialBuckets(16, 2, 14),
		}, sig),
		WriteDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "signalyard_consumer_write_duration_seconds",
			Help:    "Time to write one batch to storage, including retries (index latency).",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 14),
		}, sig),
		PipelineLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "signalyard_consumer_pipeline_latency_seconds",
			Help:    "Event timestamp to storage acknowledgement, per item. Excludes OpenSearch refresh.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 30, 60, 300},
		}, sig),
		Written: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "signalyard_consumer_items_written_total",
			Help: "Documents or samples newly stored.",
		}, sig),
		Duplicates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "signalyard_consumer_items_duplicate_total",
			Help: "Items the store already had (Kafka redelivery, deduplicated by document ID).",
		}, sig),
		Dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "signalyard_consumer_items_dropped_total",
			Help: "Items not stored and not retried, by reason.",
		}, []string{"signal", "reason"}),
		Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "signalyard_consumer_write_retries_total",
			Help: "Storage write retry attempts.",
		}, sig),
		DecodeErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "signalyard_consumer_decode_errors_total",
			Help: "Kafka records that could not be decoded as OTLP protobuf.",
		}, sig),
		CommitErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "signalyard_consumer_commit_errors_total",
			Help: "Offset commits that failed (the batch will be redelivered).",
		}, sig),
		FetchErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "signalyard_consumer_fetch_errors_total",
			Help: "Kafka fetch errors.",
		}, sig),
		Lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "signalyard_consumer_lag_records",
			Help: "End offset minus committed offset, per partition this member owns, refreshed from the brokers every few seconds.",
		}, []string{"signal", "topic", "partition"}),
		InFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "signalyard_consumer_batch_in_flight",
			Help: "1 while a polled batch is being written and not yet committed.",
		}, sig),
	}
	reg.MustRegister(m.BatchRecords, m.BatchItems, m.WriteDuration, m.PipelineLatency, m.Written,
		m.Duplicates, m.Dropped, m.Retries, m.DecodeErrors, m.CommitErrors, m.FetchErrors, m.Lag, m.InFlight)
	return m
}

// Init creates the per-signal series at zero so they are exported before the
// first batch: rate() and increase() alerts then see a restarted consumer's
// first errors instead of a series that only starts existing at 1.
func (m *Metrics) Init(signal string) {
	for _, c := range []*prometheus.CounterVec{m.Written, m.Duplicates, m.Retries, m.DecodeErrors, m.CommitErrors, m.FetchErrors} {
		c.WithLabelValues(signal)
	}
	for _, h := range []*prometheus.HistogramVec{m.BatchRecords, m.BatchItems, m.WriteDuration, m.PipelineLatency} {
		h.WithLabelValues(signal)
	}
	m.InFlight.WithLabelValues(signal).Set(0)
}

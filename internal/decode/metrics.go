package decode

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/ArianKhademi/signalyard/internal/conventions"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
)

// Label is a Prometheus label.
type Label struct{ Name, Value string }

// Sample is a Prometheus sample.
type Sample struct {
	Value       float64
	TimestampMs int64
}

// Series is one Prometheus time series with labels sorted by name.
type Series struct {
	Labels  []Label
	Samples []Sample
}

// Key returns a string that identifies the series' label set.
func (s *Series) Key() string { return labelsKey(s.Labels) }

// Drop reasons for data points the consumer cannot represent in Prometheus.
const (
	DropDeltaTemporality     = "delta_temporality"
	DropExponentialHistogram = "exponential_histogram"
	DropNoRecordedValue      = "no_recorded_value"
)

// MetricsResult is the output of Metrics.
type MetricsResult struct {
	Series []Series
	// Points is the number of OTLP data points converted.
	Points int
	// Dropped counts data points that could not be converted, by reason.
	Dropped map[string]int
}

// Metrics decodes an OTLP ExportMetricsServiceRequest into Prometheus series.
//
// Mapping:
//   - gauge and non-monotonic cumulative sum → gauge named after the metric
//   - monotonic cumulative sum → counter with a "_total" suffix
//   - cumulative histogram → _bucket{le}, _sum, _count
//   - summary → {quantile}, _sum, _count
//   - delta temporality and exponential histograms are dropped and counted
//
// Labels: the convention resource attributes become service_name,
// deployment_environment, k8s_namespace, k8s_pod, k8s_container, app_stage and
// service_version; other resource attributes are not kept. Data point
// attributes become labels with sanitized names. Samples within a series are
// sorted by timestamp.
func Metrics(payload []byte) (MetricsResult, error) {
	var req metricspb.MetricsData
	if err := proto.Unmarshal(payload, &req); err != nil {
		return MetricsResult{}, fmt.Errorf("unmarshal metrics: %w", err)
	}
	b := newSeriesBuilder()
	for _, rm := range req.GetResourceMetrics() {
		base := resourceLabels(rm.GetResource().GetAttributes())
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				b.metric(base, m)
			}
		}
	}
	return b.result(), nil
}

func resourceLabels(attrs []*commonpb.KeyValue) []Label {
	var out []Label
	for _, kv := range attrs {
		if l, ok := conventions.LabelFor(kv.GetKey()); ok {
			if v := kv.GetValue().GetStringValue(); v != "" {
				out = append(out, Label{l, v})
			}
		}
	}
	return out
}

type seriesBuilder struct {
	idx     map[string]int
	series  []Series
	points  int
	dropped map[string]int
}

func newSeriesBuilder() *seriesBuilder {
	return &seriesBuilder{idx: map[string]int{}, dropped: map[string]int{}}
}

func (b *seriesBuilder) drop(reason string, n int) { b.dropped[reason] += n }

func (b *seriesBuilder) add(labels []Label, v float64, tsNanos uint64) {
	sort.Slice(labels, func(i, j int) bool { return labels[i].Name < labels[j].Name })
	k := labelsKey(labels)
	i, ok := b.idx[k]
	if !ok {
		i = len(b.series)
		b.idx[k] = i
		b.series = append(b.series, Series{Labels: labels})
	}
	b.series[i].Samples = append(b.series[i].Samples, Sample{Value: v, TimestampMs: int64(tsNanos / 1e6)})
}

func (b *seriesBuilder) result() MetricsResult {
	for i := range b.series {
		s := b.series[i].Samples
		sort.SliceStable(s, func(x, y int) bool { return s[x].TimestampMs < s[y].TimestampMs })
	}
	return MetricsResult{Series: b.series, Points: b.points, Dropped: b.dropped}
}

// labelsFor builds the label set for one data point: resource labels, then
// data point attributes (a data point attribute never overrides a resource
// label or a reserved name), then __name__ and any extra labels.
func labelsFor(base []Label, attrs []*commonpb.KeyValue, name string, extra ...Label) []Label {
	out := make([]Label, 0, len(base)+len(attrs)+1+len(extra))
	out = append(out, base...)
	taken := make(map[string]bool, cap(out))
	for _, l := range base {
		taken[l.Name] = true
	}
	taken["__name__"] = true
	for _, l := range extra {
		taken[l.Name] = true
	}
	for _, kv := range attrs {
		n := conventions.SanitizeLabelName(kv.GetKey())
		if taken[n] {
			continue
		}
		v := anyString(kv.GetValue())
		if v == "" {
			continue
		}
		taken[n] = true
		out = append(out, Label{n, v})
	}
	out = append(out, Label{"__name__", name})
	out = append(out, extra...)
	return out
}

func noValue(flags uint32) bool {
	return flags&uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0
}

func numberValue(dp *metricspb.NumberDataPoint) float64 {
	switch v := dp.GetValue().(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble
	case *metricspb.NumberDataPoint_AsInt:
		return float64(v.AsInt)
	}
	return 0
}

func (b *seriesBuilder) numbers(base []Label, name string, dps []*metricspb.NumberDataPoint) {
	for _, dp := range dps {
		if noValue(dp.GetFlags()) {
			b.drop(DropNoRecordedValue, 1)
			continue
		}
		b.points++
		b.add(labelsFor(base, dp.GetAttributes(), name), numberValue(dp), dp.GetTimeUnixNano())
	}
}

func (b *seriesBuilder) metric(base []Label, m *metricspb.Metric) {
	name := conventions.SanitizeMetricName(m.GetName())
	switch d := m.GetData().(type) {
	case *metricspb.Metric_Gauge:
		b.numbers(base, name, d.Gauge.GetDataPoints())
	case *metricspb.Metric_Sum:
		if d.Sum.GetAggregationTemporality() == metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA {
			b.drop(DropDeltaTemporality, len(d.Sum.GetDataPoints()))
			return
		}
		if d.Sum.GetIsMonotonic() && !strings.HasSuffix(name, "_total") {
			name += "_total"
		}
		b.numbers(base, name, d.Sum.GetDataPoints())
	case *metricspb.Metric_Histogram:
		if d.Histogram.GetAggregationTemporality() == metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA {
			b.drop(DropDeltaTemporality, len(d.Histogram.GetDataPoints()))
			return
		}
		for _, dp := range d.Histogram.GetDataPoints() {
			if noValue(dp.GetFlags()) {
				b.drop(DropNoRecordedValue, 1)
				continue
			}
			b.points++
			ts := dp.GetTimeUnixNano()
			var cum uint64
			counts := dp.GetBucketCounts()
			for i, bound := range dp.GetExplicitBounds() {
				if i < len(counts) {
					cum += counts[i]
				}
				b.add(labelsFor(base, dp.GetAttributes(), name+"_bucket", Label{"le", formatFloat(bound)}), float64(cum), ts)
			}
			b.add(labelsFor(base, dp.GetAttributes(), name+"_bucket", Label{"le", "+Inf"}), float64(dp.GetCount()), ts)
			if dp.Sum != nil {
				b.add(labelsFor(base, dp.GetAttributes(), name+"_sum"), dp.GetSum(), ts)
			}
			b.add(labelsFor(base, dp.GetAttributes(), name+"_count"), float64(dp.GetCount()), ts)
		}
	case *metricspb.Metric_Summary:
		for _, dp := range d.Summary.GetDataPoints() {
			if noValue(dp.GetFlags()) {
				b.drop(DropNoRecordedValue, 1)
				continue
			}
			b.points++
			ts := dp.GetTimeUnixNano()
			for _, q := range dp.GetQuantileValues() {
				b.add(labelsFor(base, dp.GetAttributes(), name, Label{"quantile", formatFloat(q.GetQuantile())}), q.GetValue(), ts)
			}
			b.add(labelsFor(base, dp.GetAttributes(), name+"_sum"), dp.GetSum(), ts)
			b.add(labelsFor(base, dp.GetAttributes(), name+"_count"), float64(dp.GetCount()), ts)
		}
	case *metricspb.Metric_ExponentialHistogram:
		b.drop(DropExponentialHistogram, len(d.ExponentialHistogram.GetDataPoints()))
	}
}

func formatFloat(f float64) string {
	if math.IsInf(f, 1) {
		return "+Inf"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func labelsKey(ls []Label) string {
	var sb strings.Builder
	for _, l := range ls {
		sb.WriteString(l.Name)
		sb.WriteByte(0xff)
		sb.WriteString(l.Value)
		sb.WriteByte(0xfe)
	}
	return sb.String()
}

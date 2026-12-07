// Command dashgen generates the Grafana dashboards in deploy/dashboards from
// code. Run `go run ./tools/dashgen` after editing; CI fails if the committed
// JSON is out of date. All queries use the label names from
// docs/conventions.md and filter on deployment_environment.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
)

type target struct {
	Expr         string `json:"expr"`
	LegendFormat string `json:"legendFormat"`
	RefID        string `json:"refId"`
}

type panel struct {
	ID          int            `json:"id"`
	Type        string         `json:"type"`
	Title       string         `json:"title"`
	Description string         `json:"description,omitempty"`
	GridPos     map[string]int `json:"gridPos"`
	Datasource  map[string]any `json:"datasource,omitempty"`
	Targets     []target       `json:"targets,omitempty"`
	FieldConfig map[string]any `json:"fieldConfig,omitempty"`
	Options     map[string]any `json:"options,omitempty"`
	Collapsed   *bool          `json:"collapsed,omitempty"`
	Panels      []panel        `json:"panels,omitempty"`
}

var ds = map[string]any{"type": "prometheus", "uid": "prometheus"}

// env is the deployment_environment filter applied to every selector.
const env = `deployment_environment=~"$env"`

type board struct {
	panels []panel
	x, y   int
	rowH   int
	id     int
}

func (b *board) row(title string) {
	if b.x != 0 {
		b.y += b.rowH
		b.x = 0
	}
	b.id++
	f := false
	b.panels = append(b.panels, panel{ID: b.id, Type: "row", Title: title, GridPos: map[string]int{"h": 1, "w": 24, "x": 0, "y": b.y}, Collapsed: &f})
	b.y++
	b.rowH = 0
}

func (b *board) add(p panel, w, h int) {
	if b.x+w > 24 {
		b.y += b.rowH
		b.x = 0
		b.rowH = 0
	}
	b.id++
	p.ID = b.id
	p.GridPos = map[string]int{"h": h, "w": w, "x": b.x, "y": b.y}
	p.Datasource = ds
	for i := range p.Targets {
		p.Targets[i].RefID = string(rune('A' + i))
	}
	b.panels = append(b.panels, p)
	b.x += w
	b.rowH = max(b.rowH, h)
}

func ts(title, desc, unit string, targets ...target) panel {
	return panel{
		Type: "timeseries", Title: title, Description: desc, Targets: targets,
		FieldConfig: map[string]any{"defaults": map[string]any{
			"unit":   unit,
			"custom": map[string]any{"lineWidth": 1, "fillOpacity": 8, "showPoints": "never"},
		}, "overrides": []any{}},
		Options: map[string]any{
			"legend":  map[string]any{"displayMode": "list", "placement": "bottom"},
			"tooltip": map[string]any{"mode": "multi", "sort": "desc"},
		},
	}
}

func stat(title, desc, unit string, thresholds []map[string]any, t target) panel {
	return panel{
		Type: "stat", Title: title, Description: desc, Targets: []target{t},
		FieldConfig: map[string]any{"defaults": map[string]any{
			"unit":       unit,
			"thresholds": map[string]any{"mode": "absolute", "steps": thresholds},
			"color":      map[string]any{"mode": "thresholds"},
		}, "overrides": []any{}},
		Options: map[string]any{"reduceOptions": map[string]any{"calcs": []string{"lastNotNull"}}, "colorMode": "background", "graphMode": "area"},
	}
}

func steps(pairs ...any) []map[string]any {
	var out []map[string]any
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, map[string]any{"value": pairs[i], "color": pairs[i+1]})
	}
	return out
}

func t(expr, legend string) target { return target{Expr: expr, LegendFormat: legend} }

func dashboard(uid, title, desc string, panels []panel) map[string]any {
	return map[string]any{
		"uid": uid, "title": title, "description": desc,
		"tags":          []string{"signalyard"},
		"timezone":      "utc",
		"schemaVersion": 39,
		"version":       1,
		"editable":      false,
		"refresh":       "10s",
		"time":          map[string]any{"from": "now-30m", "to": "now"},
		"templating": map[string]any{"list": []any{map[string]any{
			"name": "env", "label": "deployment_environment", "type": "query", "datasource": ds,
			"query":      map[string]any{"query": "label_values(up, deployment_environment)", "refId": "env"},
			"definition": "label_values(up, deployment_environment)",
			"includeAll": true, "multi": true, "allValue": ".*",
			"current": map[string]any{"text": "All", "value": "$__all"}, "refresh": 2,
		}}},
		"panels": panels,
	}
}

func overview() map[string]any {
	b := &board{}
	b.row("Flow")
	b.add(stat("Accepted by Collector", "OTLP items accepted by the edge Collector (logs + spans + metric points).", "short", steps(nil, "blue"),
		t(`sum(rate(otelcol_receiver_accepted_log_records_total{`+env+`}[1m])) + sum(rate(otelcol_receiver_accepted_spans_total{`+env+`}[1m])) + sum(rate(otelcol_receiver_accepted_metric_points_total{`+env+`}[1m]))`, "items/s")), 6, 5)
	b.add(stat("Stored", "Items newly written to OpenSearch / Prometheus by the consumers.", "short", steps(nil, "blue"),
		t(`sum(rate(signalyard_consumer_items_written_total{`+env+`}[1m]))`, "items/s")), 6, 5)
	b.add(stat("Consumer lag", "Kafka records (OTLP batches) not yet consumed, all groups.", "short", steps(nil, "green", 100, "orange", 300, "red"),
		t(`sum(kafka_consumergroup_lag_sum{consumergroup=~"signalyard-.*",`+env+`})`, "records")), 6, 5)
	b.add(stat("Dropped (1h)", "Items permanently rejected by storage or undecodable. Should be 0.", "short", steps(nil, "green", 1, "red"),
		t(`sum(increase(signalyard_consumer_items_dropped_total{`+env+`}[1h])) + sum(increase(signalyard_consumer_decode_errors_total{`+env+`}[1h])) or vector(0)`, "items")), 6, 5)

	b.row("Per signal")
	b.add(ts("Accepted by Collector", "", "short",
		t(`sum(rate(otelcol_receiver_accepted_log_records_total{`+env+`}[1m]))`, "logs"),
		t(`sum(rate(otelcol_receiver_accepted_spans_total{`+env+`}[1m]))`, "traces"),
		t(`sum(rate(otelcol_receiver_accepted_metric_points_total{`+env+`}[1m]))`, "metrics")), 12, 8)
	b.add(ts("Written to storage", "New items acknowledged by OpenSearch (logs, spans) or Prometheus (samples).", "short",
		t(`sum by (signal) (rate(signalyard_consumer_items_written_total{`+env+`}[1m]))`, "{{signal}}")), 12, 8)
	b.add(ts("Duplicates rejected (dedupe)", "Redelivered items already in storage (bulk create → 409). Non-zero after consumer restarts and rebalances; it is the dedupe doing its job.", "short",
		t(`sum by (signal) (rate(signalyard_consumer_items_duplicate_total{`+env+`}[1m]))`, "{{signal}}")), 8, 8)
	b.add(ts("Storage write retries", "Bulk / remote-write retries (429, 5xx, timeouts).", "short",
		t(`sum by (signal) (rate(signalyard_consumer_write_retries_total{`+env+`}[1m]))`, "{{signal}}")), 8, 8)
	b.add(ts("Dropped items by reason", "Permanent rejections; see docs/runbooks/data-dropped.md.", "short",
		t(`sum by (signal, reason) (rate(signalyard_consumer_items_dropped_total{`+env+`}[5m]))`, "{{signal}} {{reason}}"),
		t(`sum by (signal) (rate(signalyard_consumer_decode_errors_total{`+env+`}[5m]))`, "{{signal}} undecodable records")), 8, 8)

	b.row("Edge and Kafka")
	b.add(ts("Collector refused / export failed", "Refused: backpressure to senders. Failed: Kafka writes that failed after retries (returned to senders).", "short",
		t(`sum by (k8s_pod) (rate(otelcol_receiver_refused_log_records_total{`+env+`}[1m]) + rate(otelcol_receiver_refused_spans_total{`+env+`}[1m]) + rate(otelcol_receiver_refused_metric_points_total{`+env+`}[1m]))`, "refused {{k8s_pod}}"),
		t(`sum by (k8s_pod) (rate(otelcol_exporter_send_failed_log_records_total{`+env+`}[1m]) + rate(otelcol_exporter_send_failed_spans_total{`+env+`}[1m]) + rate(otelcol_exporter_send_failed_metric_points_total{`+env+`}[1m]))`, "failed {{k8s_pod}}")), 12, 8)
	b.add(ts("Consumer lag by group", "", "short",
		t(`sum by (consumergroup) (kafka_consumergroup_lag_sum{consumergroup=~"signalyard-.*",`+env+`})`, "{{consumergroup}}")), 12, 8)
	b.add(ts("Consumer pods: CPU", "", "percentunit",
		t(`sum by (k8s_pod) (rate(process_cpu_seconds_total{app_stage="consumer",`+env+`}[1m]))`, "{{k8s_pod}}")), 12, 8)
	b.add(ts("Batches in flight", "1 while a consumer is writing a polled batch it has not committed yet.", "short",
		t(`sum by (k8s_pod) (signalyard_consumer_batch_in_flight{`+env+`})`, "{{k8s_pod}}")), 12, 8)
	return dashboard("signalyard-overview", "Signalyard / Pipeline overview",
		"End-to-end flow: Collector → Kafka → consumers → storage, per signal.", b.panels)
}

func kafka() map[string]any {
	b := &board{}
	b.row("Cluster")
	b.add(stat("Brokers", "Brokers known to the cluster (kafka-exporter).", "short", steps(nil, "red", 3, "green"),
		t(`max(kafka_brokers{`+env+`})`, "brokers")), 8, 5)
	b.add(stat("Under-replicated partitions", "otlp-* partitions with fewer in-sync replicas than RF=3.", "short", steps(nil, "green", 1, "red"),
		t(`sum(kafka_topic_partition_under_replicated_partition{topic=~"otlp-.*",`+env+`})`, "partitions")), 8, 5)
	b.add(stat("Total lag", "", "short", steps(nil, "green", 100, "orange", 300, "red"),
		t(`sum(kafka_consumergroup_lag_sum{consumergroup=~"signalyard-.*",`+env+`})`, "records")), 8, 5)

	b.row("Topics")
	b.add(ts("Records produced by topic", "Rate of offset growth on the otlp-* topics. One record is one OTLP batch.", "short",
		t(`sum by (topic) (rate(kafka_topic_partition_current_offset{topic=~"otlp-.*",`+env+`}[1m]))`, "{{topic}}")), 12, 8)
	b.add(ts("Collector → Kafka records by outcome", "", "short",
		t(`sum by (topic, outcome) (rate(otelcol_kafka_exporter_records_total{`+env+`}[1m]))`, "{{topic}} {{outcome}}")), 12, 8)
	b.add(ts("Under-replicated partitions by topic", "", "short",
		t(`sum by (topic) (kafka_topic_partition_under_replicated_partition{topic=~"otlp-.*",`+env+`})`, "{{topic}}")), 12, 8)
	b.add(ts("Collector → Kafka produce latency", "Produce request latency from the Collector's Kafka exporter (acks=all, so it includes replication to min ISR).", "s",
		t(`histogram_quantile(0.5, sum by (le) (rate(otelcol_kafka_exporter_write_latency_seconds_bucket{`+env+`}[1m])))`, "p50"),
		t(`histogram_quantile(0.99, sum by (le) (rate(otelcol_kafka_exporter_write_latency_seconds_bucket{`+env+`}[1m])))`, "p99")), 12, 8)

	b.row("Consumer groups")
	b.add(ts("Lag by group and topic", "", "short",
		t(`sum by (consumergroup, topic) (kafka_consumergroup_lag_sum{consumergroup=~"signalyard-.*",`+env+`})`, "{{consumergroup}} / {{topic}}")), 12, 8)
	b.add(ts("Lag by partition", "", "short",
		t(`sum by (topic, partition) (kafka_consumergroup_lag{consumergroup=~"signalyard-.*",`+env+`})`, "{{topic}}[{{partition}}]")), 12, 8)
	b.add(ts("Consumed records by group", "Rate of committed offsets.", "short",
		t(`sum by (consumergroup) (rate(kafka_consumergroup_current_offset_sum{consumergroup=~"signalyard-.*",`+env+`}[1m]))`, "{{consumergroup}}")), 12, 8)
	b.add(ts("Commit and fetch errors", "", "short",
		t(`sum by (signal) (rate(signalyard_consumer_commit_errors_total{`+env+`}[5m]))`, "commit {{signal}}"),
		t(`sum by (signal) (rate(signalyard_consumer_fetch_errors_total{`+env+`}[5m]))`, "fetch {{signal}}")), 12, 8)
	return dashboard("signalyard-kafka", "Signalyard / Kafka health",
		"Brokers, replication, topic throughput and consumer group lag for the otlp-* topics.", b.panels)
}

func latency() map[string]any {
	b := &board{}
	q := func(p, metric string) target {
		return t(fmt.Sprintf(`histogram_quantile(%s, sum by (signal, le) (rate(%s{`+env+`}[1m])))`, p, metric), "{{signal}} p"+p[2:])
	}
	b.row("End to end")
	for _, sig := range []string{"logs", "traces", "metrics"} {
		h := `signalyard_consumer_pipeline_latency_seconds_bucket{signal="` + sig + `",` + env + `}`
		b.add(ts("Event → stored: "+sig, "Event timestamp to storage acknowledgement, measured by the consumer per item. For logs and traces add up to one OpenSearch refresh interval (1 s) before the item is searchable; the load harness measures that end-to-end.", "s",
			t(`histogram_quantile(0.5, sum by (le) (rate(`+h+`[1m])))`, "p50"),
			t(`histogram_quantile(0.95, sum by (le) (rate(`+h+`[1m])))`, "p95"),
			t(`histogram_quantile(0.99, sum by (le) (rate(`+h+`[1m])))`, "p99")), 8, 8)
	}
	b.row("Stages")
	b.add(ts("Collector → Kafka produce latency p99", "", "s",
		t(`histogram_quantile(0.99, sum by (le) (rate(otelcol_kafka_exporter_write_latency_seconds_bucket{`+env+`}[1m])))`, "p99")), 8, 8)
	b.add(ts("Storage write (index) latency", "One batch: bulk requests to OpenSearch or remote write to Prometheus, including retries.", "s",
		q("0.50", "signalyard_consumer_write_duration_seconds_bucket"),
		q("0.99", "signalyard_consumer_write_duration_seconds_bucket")), 8, 8)
	b.add(ts("Batch size (items)", "Documents or samples per consumer batch.", "short",
		q("0.50", "signalyard_consumer_batch_items_bucket")), 8, 8)
	b.add(ts("Query API latency", "", "s",
		t(`histogram_quantile(0.5, sum by (route, le) (rate(signalyard_queryapi_request_duration_seconds_bucket{`+env+`}[5m])))`, "{{route}} p50"),
		t(`histogram_quantile(0.99, sum by (route, le) (rate(signalyard_queryapi_request_duration_seconds_bucket{`+env+`}[5m])))`, "{{route}} p99")), 12, 8)
	b.add(ts("Collector batch size sent to Kafka", "Items per batch flushed by the exporter queue.", "short",
		t(`histogram_quantile(0.5, sum by (le) (rate(otelcol_exporter_queue_batch_send_size_bucket{`+env+`}[1m])))`, "p50")), 12, 8)
	return dashboard("signalyard-latency", "Signalyard / Per-signal latency",
		"Where time goes for each signal: edge, Kafka, consumer batching, storage write.", b.panels)
}

func main() {
	out := flag.String("out", "deploy/dashboards", "output directory")
	flag.Parse()
	for name, d := range map[string]map[string]any{
		"pipeline-overview.json": overview(),
		"kafka-health.json":      kafka(),
		"signal-latency.json":    latency(),
	} {
		b, err := json.MarshalIndent(d, "", "  ")
		if err != nil {
			panic(err)
		}
		if err := os.WriteFile(filepath.Join(*out, name), append(b, '\n'), 0o644); err != nil {
			panic(err)
		}
	}
}

package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestSharedLogFormat(t *testing.T) {
	var buf bytes.Buffer
	log := NewWriter(&buf, "signalyard-test", "info")
	ctx := WithTrace(context.Background(), "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7")
	log.InfoContext(ctx, "flushed batch", "kafka.topic", "otlp-logs")

	var got map[string]any
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatalf("not JSON: %v: %s", err, buf.String())
	}
	want := map[string]any{
		"severity_text": "INFO",
		"body":          "flushed batch",
		"service.name":  "signalyard-test",
		"trace_id":      "4bf92f3577b34da6a3ce929d0e0e4736",
		"span_id":       "00f067aa0ba902b7",
		"kafka.topic":   "otlp-logs",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	if _, ok := got["timestamp"]; !ok {
		t.Error("missing timestamp")
	}
	for _, k := range []string{"msg", "level", "time"} {
		if _, ok := got[k]; ok {
			t.Errorf("unexpected default slog key %q", k)
		}
	}
}

func TestTraceFieldsAlwaysPresent(t *testing.T) {
	var buf bytes.Buffer
	NewWriter(&buf, "s", "info").Warn("no span")
	var got map[string]any
	_ = json.Unmarshal(buf.Bytes(), &got)
	if got["trace_id"] != "" || got["span_id"] != "" {
		t.Fatalf("want empty trace fields, got %v %v", got["trace_id"], got["span_id"])
	}
	if got["severity_text"] != "WARN" {
		t.Fatalf("severity_text = %v", got["severity_text"])
	}
}

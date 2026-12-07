package docid

import (
	"testing"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func str(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func record(body string, ts uint64) *logspb.LogRecord {
	return &logspb.LogRecord{
		TimeUnixNano: ts,
		SeverityText: "INFO",
		Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: body}},
		Attributes:   []*commonpb.KeyValue{str("a", "1"), str("b", "2")},
	}
}

func key(t *testing.T, svc string) ResourceKey {
	t.Helper()
	k, err := NewResourceKey(&resourcepb.Resource{Attributes: []*commonpb.KeyValue{str("service.name", svc)}},
		&commonpb.InstrumentationScope{Name: "scope", Version: "1"})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestSpanID(t *testing.T) {
	tid := []byte{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36}
	sid := []byte{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7}
	if got := SpanID(tid, sid); got != "4bf92f3577b34da6a3ce929d0e0e473600f067aa0ba902b7" {
		t.Fatalf("SpanID = %s", got)
	}
}

func TestLogIDStableAcrossRedelivery(t *testing.T) {
	k := key(t, "checkout")
	a, _ := LogID(k, record("hello", 1))
	// A redelivery decodes into a fresh, equal message.
	b, _ := LogID(key(t, "checkout"), record("hello", 1))
	if a != b {
		t.Fatalf("same record gave different IDs: %s vs %s", a, b)
	}
	if len(a) != 32 {
		t.Fatalf("want 32 hex chars, got %d", len(a))
	}
}

func TestLogIDDistinguishes(t *testing.T) {
	k := key(t, "checkout")
	base, _ := LogID(k, record("hello", 1))
	cases := map[string]string{}
	cases["body"], _ = LogID(k, record("hello!", 1))
	cases["timestamp"], _ = LogID(k, record("hello", 2))
	cases["resource"], _ = LogID(key(t, "payments"), record("hello", 1))
	r := record("hello", 1)
	r.Attributes = append(r.Attributes, str("c", "3"))
	cases["attribute"], _ = LogID(k, r)
	for name, id := range cases {
		if id == base {
			t.Errorf("changing %s did not change the ID", name)
		}
	}
}

func TestResourceKeyScopeBoundary(t *testing.T) {
	// "ab"+"" must not collide with "a"+"b".
	k1, _ := NewResourceKey(nil, &commonpb.InstrumentationScope{Name: "ab", Version: ""})
	k2, _ := NewResourceKey(nil, &commonpb.InstrumentationScope{Name: "a", Version: "b"})
	if string(k1) == string(k2) {
		t.Fatal("scope name/version boundary is ambiguous")
	}
}

func BenchmarkLogID(b *testing.B) {
	k, _ := NewResourceKey(&resourcepb.Resource{Attributes: []*commonpb.KeyValue{str("service.name", "x")}}, nil)
	r := record("a reasonably sized log line for the benchmark", 1)
	b.ReportAllocs()
	for b.Loop() {
		_, _ = LogID(k, r)
	}
}

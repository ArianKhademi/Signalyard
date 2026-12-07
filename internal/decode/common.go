// Package decode turns OTLP protobuf payloads read from Kafka into storage
// writes: OpenSearch documents for logs and spans, Prometheus series for
// metrics. Field and label names follow docs/conventions.md.
package decode

import (
	"encoding/base64"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/ArianKhademi/signalyard/internal/conventions"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// Load-test attributes set by cmd/loadgen. They are promoted into the
// top-level "loadgen" object so the harness can find events by sequence number.
const (
	AttrLoadgenRunID  = "loadgen.run_id"
	AttrLoadgenSeq    = "loadgen.seq"
	AttrLoadgenSeries = "loadgen.series"
)

// Doc is one OpenSearch document.
type Doc struct {
	Index     string
	ID        string
	Source    []byte
	EventTime time.Time
}

// Promoted holds the convention resource attributes as top-level fields.
type Promoted struct {
	ServiceName           string `json:"service.name,omitempty"`
	ServiceVersion        string `json:"service.version,omitempty"`
	DeploymentEnvironment string `json:"deployment.environment,omitempty"`
	K8sNamespace          string `json:"k8s.namespace.name,omitempty"`
	K8sPod                string `json:"k8s.pod.name,omitempty"`
	K8sContainer          string `json:"k8s.container.name,omitempty"`
	Stage                 string `json:"app.stage,omitempty"`
}

func (p *Promoted) set(key, val string) {
	switch key {
	case conventions.AttrServiceName:
		p.ServiceName = val
	case conventions.AttrServiceVersion:
		p.ServiceVersion = val
	case conventions.AttrDeploymentEnvironment:
		p.DeploymentEnvironment = val
	case conventions.AttrK8sNamespace:
		p.K8sNamespace = val
	case conventions.AttrK8sPod:
		p.K8sPod = val
	case conventions.AttrK8sContainer:
		p.K8sContainer = val
	case conventions.AttrStage:
		p.Stage = val
	}
}

// Scope is the instrumentation scope.
type Scope struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
}

// Loadgen carries the load-test markers, when present.
type Loadgen struct {
	RunID string `json:"run_id"`
	Seq   int64  `json:"seq"`
}

func promote(attrs []*commonpb.KeyValue) (Promoted, map[string]any) {
	var p Promoted
	m := make(map[string]any, len(attrs))
	for _, kv := range attrs {
		v := anyValue(kv.GetValue())
		m[kv.GetKey()] = v
		if s, ok := v.(string); ok {
			p.set(kv.GetKey(), s)
		}
	}
	return p, m
}

func loadgenMarkers(attrs []*commonpb.KeyValue) *Loadgen {
	var lg Loadgen
	found := 0
	for _, kv := range attrs {
		switch kv.GetKey() {
		case AttrLoadgenRunID:
			lg.RunID = kv.GetValue().GetStringValue()
			found++
		case AttrLoadgenSeq:
			lg.Seq = kv.GetValue().GetIntValue()
			found++
		}
	}
	if found < 2 {
		return nil
	}
	return &lg
}

func attrMap(attrs []*commonpb.KeyValue) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	m := make(map[string]any, len(attrs))
	for _, kv := range attrs {
		m[kv.GetKey()] = anyValue(kv.GetValue())
	}
	return m
}

// anyValue converts an OTLP AnyValue to a JSON-friendly value.
func anyValue(v *commonpb.AnyValue) any {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_BoolValue:
		return x.BoolValue
	case *commonpb.AnyValue_IntValue:
		return x.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return x.DoubleValue
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(x.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		out := make([]any, 0, len(x.ArrayValue.GetValues()))
		for _, e := range x.ArrayValue.GetValues() {
			out = append(out, anyValue(e))
		}
		return out
	case *commonpb.AnyValue_KvlistValue:
		return attrMap(x.KvlistValue.GetValues())
	default:
		return nil
	}
}

// anyString renders an AnyValue as a string (log bodies are always strings in
// the index).
func anyString(v *commonpb.AnyValue) string {
	switch x := v.GetValue().(type) {
	case nil:
		return ""
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(x.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(x.DoubleValue, 'g', -1, 64)
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(x.BoolValue)
	default:
		b, _ := jsonMarshal(anyValue(v))
		return string(b)
	}
}

func hexID(b []byte) string {
	for _, c := range b {
		if c != 0 {
			return hex.EncodeToString(b)
		}
	}
	return ""
}

// minValidTime guards against unset (zero) timestamps.
var minValidTime = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func pickTime(fallback time.Time, nanos ...uint64) time.Time {
	for _, n := range nanos {
		if n == 0 {
			continue
		}
		t := time.Unix(0, int64(n)).UTC()
		if t.After(minValidTime) {
			return t
		}
	}
	return fallback.UTC()
}

const tsLayout = "2006-01-02T15:04:05.000000000Z"

func indexName(prefix string, t time.Time) string {
	return prefix + "-" + t.UTC().Format("2006.01.02")
}

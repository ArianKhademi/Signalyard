package decode

import (
	"fmt"
	"strings"
	"time"

	"github.com/ArianKhademi/signalyard/internal/docid"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// SpansIndexPrefix is the daily index prefix for span documents.
const SpansIndexPrefix = "spans"

type spanEvent struct {
	Timestamp  string         `json:"@timestamp"`
	Name       string         `json:"name"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

type spanDoc struct {
	Timestamp     string `json:"@timestamp"`
	EndTimestamp  string `json:"end_timestamp"`
	DurationNanos int64  `json:"duration_ns"`
	TraceID       string `json:"trace_id"`
	SpanID        string `json:"span_id"`
	ParentSpanID  string `json:"parent_span_id,omitempty"`
	Name          string `json:"name"`
	Kind          string `json:"kind"`
	StatusCode    string `json:"status_code"`
	StatusMessage string `json:"status_message,omitempty"`
	Promoted
	Resource   map[string]any `json:"resource,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
	Events     []spanEvent    `json:"events,omitempty"`
	Scope      *Scope         `json:"scope,omitempty"`
	Loadgen    *Loadgen       `json:"loadgen,omitempty"`
}

// Spans decodes an OTLP ExportTraceServiceRequest into one document per span.
// The document ID is trace_id+span_id; the index is chosen from the span's
// start time.
func Spans(payload []byte, fallback time.Time) ([]Doc, error) {
	var req tracepb.TracesData
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("unmarshal traces: %w", err)
	}
	var docs []Doc
	for _, rs := range req.GetResourceSpans() {
		promoted, resource := promote(rs.GetResource().GetAttributes())
		for _, ss := range rs.GetScopeSpans() {
			var scope *Scope
			if s := ss.GetScope(); s.GetName() != "" || s.GetVersion() != "" {
				scope = &Scope{Name: s.GetName(), Version: s.GetVersion()}
			}
			for _, sp := range ss.GetSpans() {
				if len(sp.GetTraceId()) == 0 || len(sp.GetSpanId()) == 0 {
					continue // invalid span; nothing to key it on
				}
				start := pickTime(fallback, sp.GetStartTimeUnixNano())
				end := pickTime(start, sp.GetEndTimeUnixNano())
				d := spanDoc{
					Timestamp:     start.Format(tsLayout),
					EndTimestamp:  end.Format(tsLayout),
					DurationNanos: end.Sub(start).Nanoseconds(),
					TraceID:       hexID(sp.GetTraceId()),
					SpanID:        hexID(sp.GetSpanId()),
					ParentSpanID:  hexID(sp.GetParentSpanId()),
					Name:          sp.GetName(),
					Kind:          spanKind(sp.GetKind()),
					StatusCode:    statusCode(sp.GetStatus().GetCode()),
					StatusMessage: sp.GetStatus().GetMessage(),
					Promoted:      promoted,
					Resource:      resource,
					Attributes:    attrMap(sp.GetAttributes()),
					Scope:         scope,
					Loadgen:       loadgenMarkers(sp.GetAttributes()),
				}
				for _, ev := range sp.GetEvents() {
					d.Events = append(d.Events, spanEvent{
						Timestamp:  pickTime(start, ev.GetTimeUnixNano()).Format(tsLayout),
						Name:       ev.GetName(),
						Attributes: attrMap(ev.GetAttributes()),
					})
				}
				src, err := jsonMarshal(&d)
				if err != nil {
					return nil, err
				}
				docs = append(docs, Doc{
					Index:     indexName(SpansIndexPrefix, start),
					ID:        docid.SpanID(sp.GetTraceId(), sp.GetSpanId()),
					Source:    src,
					EventTime: end,
				})
			}
		}
	}
	return docs, nil
}

func spanKind(k tracepb.Span_SpanKind) string {
	s := strings.TrimPrefix(k.String(), "SPAN_KIND_")
	return strings.ToLower(s)
}

func statusCode(c tracepb.Status_StatusCode) string {
	return strings.ToLower(strings.TrimPrefix(c.String(), "STATUS_CODE_"))
}

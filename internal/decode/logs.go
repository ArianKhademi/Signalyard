package decode

import (
	"fmt"
	"time"

	"github.com/ArianKhademi/signalyard/internal/docid"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

// LogsIndexPrefix is the daily index prefix for log documents.
const LogsIndexPrefix = "logs"

type logDoc struct {
	Timestamp         string `json:"@timestamp"`
	ObservedTimestamp string `json:"observed_timestamp,omitempty"`
	TraceID           string `json:"trace_id"`
	SpanID            string `json:"span_id"`
	SeverityText      string `json:"severity_text"`
	SeverityNumber    int32  `json:"severity_number"`
	Body              string `json:"body"`
	Promoted
	Resource   map[string]any `json:"resource,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
	Scope      *Scope         `json:"scope,omitempty"`
	Loadgen    *Loadgen       `json:"loadgen,omitempty"`
}

// Logs decodes an OTLP ExportLogsServiceRequest (the Collector Kafka
// exporter's otlp_proto encoding) into documents. fallback is used as the
// event time for records with neither time_unix_nano nor
// observed_time_unix_nano; pass the Kafka record timestamp so the choice is
// stable across redeliveries.
func Logs(payload []byte, fallback time.Time) ([]Doc, error) {
	var req logspb.LogsData
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("unmarshal logs: %w", err)
	}
	var docs []Doc
	for _, rl := range req.GetResourceLogs() {
		promoted, resource := promote(rl.GetResource().GetAttributes())
		for _, sl := range rl.GetScopeLogs() {
			key, err := docid.NewResourceKey(rl.GetResource(), sl.GetScope())
			if err != nil {
				return nil, err
			}
			var scope *Scope
			if s := sl.GetScope(); s.GetName() != "" || s.GetVersion() != "" {
				scope = &Scope{Name: s.GetName(), Version: s.GetVersion()}
			}
			for _, lr := range sl.GetLogRecords() {
				id, err := docid.LogID(key, lr)
				if err != nil {
					return nil, err
				}
				t := pickTime(fallback, lr.GetTimeUnixNano(), lr.GetObservedTimeUnixNano())
				d := logDoc{
					Timestamp:      t.Format(tsLayout),
					TraceID:        hexID(lr.GetTraceId()),
					SpanID:         hexID(lr.GetSpanId()),
					SeverityText:   severityText(lr.GetSeverityText(), int32(lr.GetSeverityNumber())),
					SeverityNumber: int32(lr.GetSeverityNumber()),
					Body:           anyString(lr.GetBody()),
					Promoted:       promoted,
					Resource:       resource,
					Attributes:     attrMap(lr.GetAttributes()),
					Scope:          scope,
					Loadgen:        loadgenMarkers(lr.GetAttributes()),
				}
				if o := lr.GetObservedTimeUnixNano(); o != 0 {
					d.ObservedTimestamp = time.Unix(0, int64(o)).UTC().Format(tsLayout)
				}
				src, err := jsonMarshal(&d)
				if err != nil {
					return nil, err
				}
				docs = append(docs, Doc{Index: indexName(LogsIndexPrefix, t), ID: id, Source: src, EventTime: t})
			}
		}
	}
	return docs, nil
}

// severityText fills in severity_text from severity_number when the producer
// left it empty (OTel severity number ranges).
func severityText(text string, num int32) string {
	if text != "" {
		return text
	}
	switch {
	case num <= 0:
		return ""
	case num <= 4:
		return "TRACE"
	case num <= 8:
		return "DEBUG"
	case num <= 12:
		return "INFO"
	case num <= 16:
		return "WARN"
	case num <= 20:
		return "ERROR"
	default:
		return "FATAL"
	}
}

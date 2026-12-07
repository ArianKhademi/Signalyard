// Package docid derives deterministic OpenSearch document IDs from OTLP
// records, so that a record redelivered by Kafka overwrites nothing and is
// rejected as a duplicate (bulk "create" returns 409) instead of being stored
// twice.
package docid

import (
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"sync"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

var marshal = proto.MarshalOptions{Deterministic: true}

var hashers = sync.Pool{New: func() any { return sha256.New() }}

// SpanID returns the document ID of a span: hex(trace_id) + hex(span_id).
// Trace and span IDs are globally unique by the OTel spec, so no hashing is
// needed.
func SpanID(traceID, spanID []byte) string {
	b := make([]byte, 0, 2*(len(traceID)+len(spanID)))
	b = hex.AppendEncode(b, traceID)
	b = hex.AppendEncode(b, spanID)
	return string(b)
}

// ResourceKey is the deterministic encoding of a resource and scope, computed
// once per ResourceLogs/ScopeLogs and reused for each of their records.
type ResourceKey []byte

// NewResourceKey encodes a resource and instrumentation scope.
func NewResourceKey(res *resourcepb.Resource, scope *commonpb.InstrumentationScope) (ResourceKey, error) {
	var out []byte
	if res != nil {
		b, err := marshal.Marshal(res)
		if err != nil {
			return nil, err
		}
		out = append(out, b...)
	}
	out = append(out, 0)
	if scope != nil {
		out = append(out, scope.GetName()...)
		out = append(out, 0)
		out = append(out, scope.GetVersion()...)
	}
	out = append(out, 0)
	return out, nil
}

// LogID returns the document ID of a log record: the first 16 bytes of
// SHA-256(resource key || deterministic protobuf of the record), hex encoded.
// Two byte-identical deliveries of the same record always produce the same ID.
// Two distinct records that are identical in every field (timestamp, body,
// attributes, resource) also collapse into one document; that is accepted.
func LogID(key ResourceKey, rec *logspb.LogRecord) (string, error) {
	b, err := marshal.Marshal(rec)
	if err != nil {
		return "", err
	}
	h := hashers.Get().(hash.Hash)
	h.Reset()
	h.Write(key)
	h.Write(b)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	hashers.Put(h)
	return hex.EncodeToString(sum[:16]), nil
}

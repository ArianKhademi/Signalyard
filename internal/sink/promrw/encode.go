// Package promrw writes series to a Prometheus remote-write (v1) endpoint.
package promrw

import (
	"math"

	"github.com/ArianKhademi/signalyard/internal/decode"
	"google.golang.org/protobuf/encoding/protowire"
)

// Encode serializes series as a prometheus.WriteRequest protobuf:
//
//	message WriteRequest { repeated TimeSeries timeseries = 1; }
//	message TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
//	message Label        { string name = 1; string value = 2; }
//	message Sample       { double value = 1; int64 timestamp = 2; }
//
// Hand-encoding avoids pulling the Prometheus module graph in for four
// messages.
func Encode(series []decode.Series) []byte {
	buf := make([]byte, 0, 64*len(series))
	var ts, inner []byte
	for _, s := range series {
		ts = ts[:0]
		for _, l := range s.Labels {
			inner = inner[:0]
			inner = protowire.AppendTag(inner, 1, protowire.BytesType)
			inner = protowire.AppendString(inner, l.Name)
			inner = protowire.AppendTag(inner, 2, protowire.BytesType)
			inner = protowire.AppendString(inner, l.Value)
			ts = protowire.AppendTag(ts, 1, protowire.BytesType)
			ts = protowire.AppendBytes(ts, inner)
		}
		for _, smp := range s.Samples {
			inner = inner[:0]
			inner = protowire.AppendTag(inner, 1, protowire.Fixed64Type)
			inner = protowire.AppendFixed64(inner, math.Float64bits(smp.Value))
			inner = protowire.AppendTag(inner, 2, protowire.VarintType)
			inner = protowire.AppendVarint(inner, uint64(smp.TimestampMs))
			ts = protowire.AppendTag(ts, 2, protowire.BytesType)
			ts = protowire.AppendBytes(ts, inner)
		}
		buf = protowire.AppendTag(buf, 1, protowire.BytesType)
		buf = protowire.AppendBytes(buf, ts)
	}
	return buf
}

package promrw

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ArianKhademi/signalyard/internal/decode"
	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

// decodeWR is an independent decoder used to check Encode.
func decodeWR(t *testing.T, b []byte) []decode.Series {
	t.Helper()
	var out []decode.Series
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if num != 1 || typ != protowire.BytesType {
			t.Fatalf("bad top-level tag %d/%d", num, typ)
		}
		b = b[n:]
		tsb, n := protowire.ConsumeBytes(b)
		b = b[n:]
		var s decode.Series
		for len(tsb) > 0 {
			num, _, n := protowire.ConsumeTag(tsb)
			tsb = tsb[n:]
			inner, n := protowire.ConsumeBytes(tsb)
			tsb = tsb[n:]
			switch num {
			case 1:
				var l decode.Label
				for len(inner) > 0 {
					f, _, n := protowire.ConsumeTag(inner)
					inner = inner[n:]
					v, n := protowire.ConsumeString(inner)
					inner = inner[n:]
					if f == 1 {
						l.Name = v
					} else {
						l.Value = v
					}
				}
				s.Labels = append(s.Labels, l)
			case 2:
				var smp decode.Sample
				for len(inner) > 0 {
					f, _, n := protowire.ConsumeTag(inner)
					inner = inner[n:]
					if f == 1 {
						v, n := protowire.ConsumeFixed64(inner)
						inner = inner[n:]
						smp.Value = math.Float64frombits(v)
					} else {
						v, n := protowire.ConsumeVarint(inner)
						inner = inner[n:]
						smp.TimestampMs = int64(v)
					}
				}
				s.Samples = append(s.Samples, smp)
			}
		}
		out = append(out, s)
	}
	return out
}

var testSeries = []decode.Series{
	{
		Labels:  []decode.Label{{Name: "__name__", Value: "up"}, {Name: "service_name", Value: "a"}},
		Samples: []decode.Sample{{Value: 1, TimestampMs: 1000}, {Value: 0.5, TimestampMs: 2000}},
	},
	{
		Labels:  []decode.Label{{Name: "__name__", Value: "x"}},
		Samples: []decode.Sample{{Value: -3, TimestampMs: 1765000000000}},
	},
}

func TestEncodeRoundTrip(t *testing.T) {
	got := decodeWR(t, Encode(testSeries))
	if len(got) != 2 {
		t.Fatalf("got %d series", len(got))
	}
	for i := range testSeries {
		if len(got[i].Labels) != len(testSeries[i].Labels) || len(got[i].Samples) != len(testSeries[i].Samples) {
			t.Fatalf("series %d mismatch: %+v", i, got[i])
		}
		for j, l := range testSeries[i].Labels {
			if got[i].Labels[j] != l {
				t.Errorf("label %d/%d = %v want %v", i, j, got[i].Labels[j], l)
			}
		}
		for j, s := range testSeries[i].Samples {
			if got[i].Samples[j] != s {
				t.Errorf("sample %d/%d = %v want %v", i, j, got[i].Samples[j], s)
			}
		}
	}
}

func fastClient(url string) *Client {
	c := New(url)
	c.RetryInitial, c.RetryMax = time.Millisecond, 2*time.Millisecond
	return c
}

func TestWriteRetriesThenSucceeds(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Encoding") != "snappy" {
			t.Error("missing snappy encoding")
		}
		raw, _ := io.ReadAll(r.Body)
		if _, err := snappy.Decode(nil, raw); err != nil {
			t.Errorf("body is not snappy: %v", err)
		}
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	res, err := fastClient(srv.URL).Write(context.Background(), testSeries)
	if err != nil {
		t.Fatal(err)
	}
	if res.Written != 3 || res.Retries != 2 {
		t.Fatalf("res = %+v", res)
	}
}

func TestWriteDropsOn400(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "out of bounds", http.StatusBadRequest)
	}))
	defer srv.Close()
	res, err := fastClient(srv.URL).Write(context.Background(), testSeries)
	if _, ok := err.(*RejectedError); !ok {
		t.Fatalf("want RejectedError, got %v", err)
	}
	if res.Dropped["status_400"] != 3 || res.Written != 0 {
		t.Fatalf("res = %+v", res)
	}
}

func TestWriteStopsOnContextCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := fastClient(srv.URL).Write(ctx, testSeries); err == nil {
		t.Fatal("want error after context deadline")
	}
}

package loadgen

import (
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ArianKhademi/signalyard/internal/decode"
	"google.golang.org/protobuf/proto"
)

func TestPickerFollowsMix(t *testing.T) {
	p := newPicker(map[string]float64{Logs: 0.5, Traces: 0.3, Metrics: 0.2}, true)
	got := map[string]int{}
	for i := 0; i < 1000; i++ {
		got[p.next()]++
	}
	if got[Logs] != 500 || got[Traces] != 300 || got[Metrics] != 200 {
		t.Fatalf("picks = %v", got)
	}
	if p := newPicker(map[string]float64{Logs: 1, Metrics: 1}, false); p.next() != Logs || p.next() != Logs {
		t.Fatal("metrics picked for a worker without series")
	}
}

func TestBitset(t *testing.T) {
	var b Bitset
	for _, i := range []int64{0, 63, 64, 1000} {
		b.Set(i)
	}
	if !b.Has(63) || !b.Has(1000) || b.Has(1) || b.Has(5000) || b.Count() != 4 {
		t.Fatal("bitset broken")
	}
}

func TestPercentileNearestRank(t *testing.T) {
	xs := make([]float64, 100)
	for i := range xs {
		xs[i] = float64(i + 1)
	}
	if Percentile(xs, 50) != 50 || Percentile(xs, 99) != 99 || Percentile(xs, 100) != 100 {
		t.Fatalf("p50=%v p99=%v", Percentile(xs, 50), Percentile(xs, 99))
	}
	if Percentile([]float64{7}, 99) != 7 {
		t.Fatal("single element")
	}
}

func gen() *Generator {
	return &Generator{cfg: Config{RunID: "r", Environment: "test"}}
}

func TestBuildLogsCarriesSeqs(t *testing.T) {
	req := gen().buildLogs(100, 10, time.Unix(1765000000, 0))
	b, _ := proto.Marshal(req)
	docs, err := decode.Logs(b, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 10 {
		t.Fatalf("docs = %d", len(docs))
	}
	for i, d := range docs {
		var m struct {
			Loadgen *decode.Loadgen `json:"loadgen"`
		}
		if err := json.Unmarshal(d.Source, &m); err != nil || m.Loadgen == nil || m.Loadgen.RunID != "r" {
			t.Fatalf("doc %d has no loadgen markers: %s", i, d.Source)
		}
	}
}

func TestBuildSpansFormTraces(t *testing.T) {
	req := gen().buildSpans(0, 8, time.Unix(1765000000, 0))
	b, _ := proto.Marshal(req)
	docs, err := decode.Spans(b, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	traces := map[string]int{}
	for _, d := range docs {
		traces[d.ID[:32]]++
	}
	if len(docs) != 8 || len(traces) != 2 {
		t.Fatalf("docs=%d traces=%v", len(docs), traces)
	}
}

func TestBuildMetricsStrictlyIncreasingPerSeries(t *testing.T) {
	series := []*seriesState{{id: 1}, {id: 2}}
	now := time.UnixMilli(1765000000000)
	_, pts := gen().buildMetrics(series, 11, now)
	_, pts2 := gen().buildMetrics(series, 10, now) // same wall clock again
	if len(pts) != 11 || len(pts2) != 10 {
		t.Fatalf("want exactly n points, got %d and %d", len(pts), len(pts2))
	}
	last := map[int]int64{}
	next := map[int]int64{}
	for _, p := range append(pts, pts2...) {
		if p.tsMs <= last[p.series] {
			t.Fatalf("timestamp not increasing for series %d", p.series)
		}
		if p.seq != next[p.series] {
			t.Fatalf("seq gap in series %d: %d", p.series, p.seq)
		}
		last[p.series], next[p.series] = p.tsMs, p.seq+1
	}
}

func TestProberSelectsEveryNth(t *testing.T) {
	p := NewProber(nil, "", "r", map[string]int64{Logs: 10}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	p.AddRange(Logs, 95, 30, time.Now()) // 95..124 → 100, 110, 120
	if p.Pending() != 3 {
		t.Fatalf("pending = %d", p.Pending())
	}
}

func TestSummarizeKeepsTimeoutsInTheTail(t *testing.T) {
	lat := make([]float64, 0, 98)
	for i := range 98 {
		lat = append(lat, float64(i+1))
	}
	st := summarize(lat, 2, 0, 180000)
	if st.Probes != 98 || st.Timeouts != 2 || st.CensoredAt != 180000 {
		t.Fatalf("counts: %+v", st)
	}
	if st.P95 != 95 || st.P99 != 180000 || st.Max != 180000 {
		t.Fatalf("percentiles: %+v", st)
	}
	if st := summarize(lat, 0, 0, 180000); st.CensoredAt != 0 || st.P99 != 98 {
		t.Fatalf("no timeouts: %+v", st)
	}
}

package query

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
)

type fakeBackends struct {
	mu        sync.Mutex
	osBodies  []string
	osPaths   []string
	promQuery url.Values
	osDown    bool
	promDown  bool
}

const span1 = `{"@timestamp":"2026-12-07T15:00:00.000000000Z","end_timestamp":"2026-12-07T15:00:01.000000000Z","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","name":"GET /","service.name":"frontend"}`
const span2 = `{"@timestamp":"2026-12-07T15:00:00.200000000Z","end_timestamp":"2026-12-07T15:00:00.500000000Z","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b8","parent_span_id":"00f067aa0ba902b7","name":"charge","service.name":"checkout"}`
const log1 = `{"@timestamp":"2026-12-07T15:00:00.300000000Z","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b8","severity_text":"ERROR","body":"card declined","service.name":"checkout"}`

func (f *fakeBackends) os() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.osBodies = append(f.osBodies, string(b))
		f.osPaths = append(f.osPaths, r.URL.Path)
		down := f.osDown
		f.mu.Unlock()
		if down {
			http.Error(w, `{"error":"down"}`, 503)
			return
		}
		body := string(b)
		switch {
		case strings.HasPrefix(r.URL.Path, "/spans-") && strings.Contains(body, `"aggs"`):
			io.WriteString(w, `{"hits":{"total":{"value":2},"hits":[]},"aggregations":{"traces":{"buckets":[{"key":"4bf92f3577b34da6a3ce929d0e0e4736"}]}}}`)
		case strings.HasPrefix(r.URL.Path, "/spans-"):
			io.WriteString(w, `{"hits":{"total":{"value":2},"hits":[{"_source":`+span1+`},{"_source":`+span2+`}]}}`)
		case strings.HasPrefix(r.URL.Path, "/logs-"):
			io.WriteString(w, `{"hits":{"total":{"value":5},"hits":[{"_source":`+log1+`}]}}`)
		default:
			http.NotFound(w, r)
		}
	})
}

func (f *fakeBackends) prom() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		f.mu.Lock()
		f.promQuery = r.PostForm
		down := f.promDown
		f.mu.Unlock()
		if down {
			http.Error(w, "boom", 500)
			return
		}
		io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[
			{"metric":{"__name__":"http_requests_total","service_name":"checkout"},"values":[[1765119600,"1"],[1765119660,"3"]]},
			{"metric":{"__name__":"up","service_name":"checkout"},"values":[[1765119600,"1"]]}]}}`)
	})
}

func setup(t *testing.T) (*fakeBackends, *httptest.Server) {
	f := &fakeBackends{}
	osSrv := httptest.NewServer(f.os())
	promSrv := httptest.NewServer(f.prom())
	t.Cleanup(osSrv.Close)
	t.Cleanup(promSrv.Close)
	svc := &Service{OS: opensearch.New(osSrv.URL), Prom: NewPromClient(promSrv.URL)}
	h := NewHandler(svc, []byte("openapi: 3.1.0\n"), slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	h.now = func() time.Time { return time.Date(2026, 12, 7, 15, 10, 0, 0, time.UTC) }
	api := httptest.NewServer(h.Routes())
	t.Cleanup(api.Close)
	return f, api
}

func get(t *testing.T, url string) (int, Response) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var r Response
	_ = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r
}

func TestCorrelateValidation(t *testing.T) {
	_, api := setup(t)
	cases := []string{
		"/v1/correlate",
		"/v1/correlate?service.name=x&start=nope",
		"/v1/correlate?service.name=x&start=2026-12-07T15:00:00Z&end=2026-12-07T14:00:00Z",
		"/v1/correlate?service.name=x&start=2026-12-01T00:00:00Z&end=2026-12-07T00:00:00Z",
		"/v1/correlate?service.name=x&limit.logs=-1",
		"/v1/traces/xyz",
	}
	for _, c := range cases {
		code, _ := get(t, api.URL+c)
		if code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", c, code)
		}
	}
}

func TestCorrelateByService(t *testing.T) {
	f, api := setup(t)
	code, r := get(t, api.URL+"/v1/correlate?service.name=checkout&start=2026-12-07T14:55:00Z&end=2026-12-07T15:05:00Z&limit.series=1")
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	if r.Partial || len(r.Warnings) != 0 {
		t.Fatalf("unexpected partial: %v", r.Warnings)
	}
	if len(r.Traces) != 1 || len(r.Traces[0].Spans) != 2 || strings.Join(r.Traces[0].Services, ",") != "checkout,frontend" {
		t.Fatalf("traces = %+v", r.Traces)
	}
	if len(r.Logs) != 1 || len(r.Metrics) != 1 {
		t.Fatalf("logs=%d metrics=%d", len(r.Logs), len(r.Metrics))
	}
	if r.Metrics[0].Labels["service_name"] != "checkout" {
		t.Fatalf("metric labels = %v", r.Metrics[0].Labels)
	}
	if strings.Join(r.Truncated, ",") != "logs,metrics" && strings.Join(r.Truncated, ",") != "metrics,logs" {
		t.Fatalf("truncated = %v", r.Truncated)
	}
	if q := f.promQuery.Get("query"); q != `{service_name="checkout"}` {
		t.Fatalf("prom query = %s", q)
	}
	// Every OpenSearch query that filters by service must use the convention field.
	found := false
	for _, b := range f.osBodies {
		if strings.Contains(b, `"service.name":"checkout"`) {
			found = true
		}
	}
	if !found {
		t.Fatalf("no OpenSearch query filtered on service.name: %v", f.osBodies)
	}
}

func TestCorrelateByTrace(t *testing.T) {
	f, api := setup(t)
	code, r := get(t, api.URL+"/v1/traces/4BF92F3577B34DA6A3CE929D0E0E4736")
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	if len(r.Traces) != 1 || len(r.Logs) != 1 || len(r.Metrics) != 2 {
		t.Fatalf("traces=%d logs=%d metrics=%d", len(r.Traces), len(r.Logs), len(r.Metrics))
	}
	if q := f.promQuery.Get("query"); q != `{service_name=~"checkout|frontend"}` {
		t.Fatalf("prom query = %s", q)
	}
	wantStart := time.Date(2026, 12, 7, 14, 55, 0, 0, time.UTC)
	wantEnd := time.Date(2026, 12, 7, 15, 5, 1, 0, time.UTC)
	if !r.Query.Start.Equal(wantStart) || !r.Query.End.Equal(wantEnd) {
		t.Fatalf("window = %s..%s", r.Query.Start, r.Query.End)
	}
	for _, b := range f.osBodies {
		if strings.Contains(b, "4BF92F") {
			t.Fatal("trace id was not lowercased")
		}
	}
}

func TestPartialAndTotalFailure(t *testing.T) {
	f, api := setup(t)
	f.promDown = true
	code, r := get(t, api.URL+"/v1/correlate?service.name=checkout")
	if code != 200 || !r.Partial || len(r.Warnings) != 1 || len(r.Logs) != 1 {
		t.Fatalf("code=%d partial=%v warnings=%v", code, r.Partial, r.Warnings)
	}
	f.osDown = true
	code, r = get(t, api.URL+"/v1/correlate?service.name=checkout")
	if code != http.StatusBadGateway || !r.Partial {
		t.Fatalf("code=%d partial=%v", code, r.Partial)
	}
}

func TestStep(t *testing.T) {
	s := time.Unix(0, 0)
	if got := Step(s, s.Add(time.Minute)); got != time.Second {
		t.Errorf("1m window step = %s", got)
	}
	if got := Step(s, s.Add(24*time.Hour)); got != 6*time.Minute {
		t.Errorf("24h window step = %s", got)
	}
}

func TestParseTime(t *testing.T) {
	a, err := ParseTime("1765119600.5")
	if err != nil || a.UnixMilli() != 1765119600500 {
		t.Fatalf("unix: %v %v", a, err)
	}
	if _, err := ParseTime("2026-12-07T15:00:00Z"); err != nil {
		t.Fatal(err)
	}
}

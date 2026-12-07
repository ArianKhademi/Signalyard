package query

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// PromClient queries the Prometheus HTTP API.
type PromClient struct {
	URL  string
	HTTP *http.Client
}

// NewPromClient returns a client for baseURL (e.g. http://prometheus:9090).
func NewPromClient(baseURL string) *PromClient {
	return &PromClient{URL: strings.TrimRight(baseURL, "/"), HTTP: &http.Client{Timeout: 20 * time.Second}}
}

// MetricSeries is one series in a correlation response. Labels use the
// Prometheus label names from docs/conventions.md.
type MetricSeries struct {
	Labels  map[string]string `json:"labels"`
	Samples [][2]any          `json:"samples"` // [unix seconds (float), value (string)]
}

type promResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
	Data      struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Values [][2]any          `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// QueryRange runs a range query and returns at most limit series.
func (c *PromClient) QueryRange(ctx context.Context, q string, start, end time.Time, step time.Duration, limit int) ([]MetricSeries, bool, error) {
	v := url.Values{}
	v.Set("query", q)
	v.Set("start", strconv.FormatFloat(float64(start.UnixMilli())/1000, 'f', 3, 64))
	v.Set("end", strconv.FormatFloat(float64(end.UnixMilli())/1000, 'f', 3, 64))
	v.Set("step", strconv.FormatFloat(step.Seconds(), 'f', -1, 64))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+"/api/v1/query_range", strings.NewReader(v.Encode()))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, false, err
	}
	var pr promResponse
	if err := json.Unmarshal(raw, &pr); err != nil {
		return nil, false, fmt.Errorf("prometheus status %d: %.200s", resp.StatusCode, raw)
	}
	if pr.Status != "success" {
		return nil, false, fmt.Errorf("prometheus %s: %s", pr.ErrorType, pr.Error)
	}
	out := make([]MetricSeries, 0, min(len(pr.Data.Result), limit))
	for i, r := range pr.Data.Result {
		if i == limit {
			return out, true, nil
		}
		out = append(out, MetricSeries{Labels: r.Metric, Samples: r.Values})
	}
	return out, false, nil
}

// promString quotes s as a PromQL string literal.
func promString(s string) string { return strconv.Quote(s) }

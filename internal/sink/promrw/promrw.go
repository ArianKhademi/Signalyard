package promrw

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/ArianKhademi/signalyard/internal/decode"
	"github.com/ArianKhademi/signalyard/internal/sink"
	"github.com/klauspost/compress/snappy"
)

// Client writes to a remote-write receiver such as Prometheus started with
// --web.enable-remote-write-receiver.
//
// Idempotency: Prometheus keeps one sample per (series, timestamp). Re-sending
// a sample that is already stored with the same value is accepted without
// creating a second sample, so Kafka redelivery cannot duplicate metric data.
// Prometheus needs an out-of-order window
// (storage.tsdb.out_of_order_time_window) so that redelivered samples older
// than the series head are accepted as no-ops instead of rejected.
type Client struct {
	URL          string
	HTTP         *http.Client
	RetryInitial time.Duration
	RetryMax     time.Duration
}

// New returns a client for the full write URL, e.g. http://prometheus:9090/api/v1/write.
func New(url string) *Client {
	return &Client{
		URL:          url,
		HTTP:         &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 64}},
		RetryInitial: 100 * time.Millisecond,
		RetryMax:     5 * time.Second,
	}
}

// Write sends series in one request. 2xx: all written. 429, 5xx and transport
// errors: retried until success or ctx ends. Other 4xx: dropped and counted
// (Prometheus answers 400 for samples outside the out-of-order window or with
// invalid labels, and retrying cannot fix them).
func (c *Client) Write(ctx context.Context, series []decode.Series) (sink.Result, error) {
	var res sink.Result
	if len(series) == 0 {
		return res, nil
	}
	samples := 0
	for _, s := range series {
		samples += len(s.Samples)
	}
	body := snappy.Encode(nil, Encode(series))
	bo := sink.Backoff{Initial: c.RetryInitial, Max: c.RetryMax}
	for {
		status, msg, err := c.post(ctx, body)
		switch {
		case err == nil && status/100 == 2:
			res.Written = samples
			return res, nil
		case err == nil && status != http.StatusTooManyRequests && status < 500:
			res.AddDropped(fmt.Sprintf("status_%d", status), samples)
			return res, &RejectedError{Status: status, Body: msg}
		}
		res.Retries++
		if werr := bo.Wait(ctx); werr != nil {
			return res, werr
		}
	}
}

// RejectedError reports a permanent 4xx rejection. The samples are already
// counted as dropped; callers log it and carry on.
type RejectedError struct {
	Status int
	Body   string
}

func (e *RejectedError) Error() string {
	return fmt.Sprintf("remote write rejected with %d: %s", e.Status, e.Body)
}

func (c *Client) post(ctx context.Context, body []byte) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return resp.StatusCode, string(b), nil
}

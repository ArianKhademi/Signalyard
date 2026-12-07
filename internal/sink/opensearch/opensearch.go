// Package opensearch writes documents to OpenSearch with the bulk API.
//
// Every document is sent with the "create" action and a deterministic _id.
// A 409 response means the document is already stored (Kafka redelivered it)
// and counts as a duplicate, not an error. 429 and 5xx item failures and
// transport errors are retried with backoff until they succeed or the context
// ends; other 4xx item failures are dropped and counted.
package opensearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ArianKhademi/signalyard/internal/decode"
	"github.com/ArianKhademi/signalyard/internal/sink"
)

// Client is a minimal OpenSearch bulk client.
type Client struct {
	URL      string
	HTTP     *http.Client
	Username string
	Password string
	// Backoff bounds for retries.
	RetryInitial time.Duration
	RetryMax     time.Duration
}

// New returns a client for baseURL (e.g. http://opensearch:9200).
func New(baseURL string) *Client {
	return &Client{
		URL:          strings.TrimRight(baseURL, "/"),
		HTTP:         &http.Client{Timeout: 60 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 64}},
		RetryInitial: 100 * time.Millisecond,
		RetryMax:     5 * time.Second,
	}
}

type bulkResponse struct {
	Errors bool `json:"errors"`
	Items  []map[string]struct {
		Status int `json:"status"`
		Error  *struct {
			Type   string `json:"type"`
			Reason string `json:"reason"`
		} `json:"error"`
	} `json:"items"`
}

// ErrDropped wraps permanent item failures for logging.
var ErrDropped = errors.New("documents rejected")

// Write bulk-indexes docs. It returns only when every document is stored,
// known duplicate or permanently rejected, or when ctx ends (then err is
// ctx.Err() and the caller must not commit offsets).
func (c *Client) Write(ctx context.Context, docs []decode.Doc) (sink.Result, error) {
	var res sink.Result
	pending := docs
	bo := sink.Backoff{Initial: c.RetryInitial, Max: c.RetryMax}
	var lastErr error
	for len(pending) > 0 {
		retry, err := c.bulkOnce(ctx, pending, &res)
		if err != nil {
			lastErr = err
			retry = pending // whole request failed: retry all
		}
		if len(retry) == 0 {
			break
		}
		res.Retries++
		if werr := bo.Wait(ctx); werr != nil {
			if lastErr != nil {
				return res, fmt.Errorf("%w (last error: %v)", werr, lastErr)
			}
			return res, werr
		}
		pending = retry
	}
	return res, nil
}

func (c *Client) bulkOnce(ctx context.Context, docs []decode.Doc, res *sink.Result) ([]decode.Doc, error) {
	var body bytes.Buffer
	body.Grow(len(docs) * 512)
	for _, d := range docs {
		body.WriteString(`{"create":{"_index":`)
		writeJSONString(&body, d.Index)
		body.WriteString(`,"_id":`)
		writeJSONString(&body, d.ID)
		body.WriteString("}}\n")
		body.Write(d.Source)
		body.WriteByte('\n')
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+"/_bulk?filter_path=errors,items.*.status,items.*.error.type,items.*.error.reason", &body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if c.Username != "" {
		req.SetBasicAuth(c.Username, c.Password)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("bulk request: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read bulk response: %w", err)
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return nil, fmt.Errorf("bulk status %d: %s", resp.StatusCode, truncate(raw))
	}
	if resp.StatusCode >= 400 {
		// The whole request is malformed; retrying will not help.
		res.AddDropped(fmt.Sprintf("bulk_%d", resp.StatusCode), len(docs))
		return nil, nil
	}
	var br bulkResponse
	if err := json.Unmarshal(raw, &br); err != nil {
		return nil, fmt.Errorf("decode bulk response: %w", err)
	}
	if len(br.Items) != len(docs) {
		return nil, fmt.Errorf("bulk response has %d items for %d docs", len(br.Items), len(docs))
	}
	var retry []decode.Doc
	for i, item := range br.Items {
		for _, r := range item { // one key: "create"
			switch {
			case r.Status >= 200 && r.Status < 300:
				res.Written++
			case r.Status == http.StatusConflict:
				res.Duplicates++
			case r.Status == http.StatusTooManyRequests || r.Status >= 500:
				retry = append(retry, docs[i])
			default:
				reason := fmt.Sprintf("status_%d", r.Status)
				if r.Error != nil && r.Error.Type != "" {
					reason = r.Error.Type
				}
				res.AddDropped(reason, 1)
			}
		}
	}
	return retry, nil
}

func writeJSONString(b *bytes.Buffer, s string) {
	enc, _ := json.Marshal(s)
	b.Write(enc)
}

func truncate(b []byte) string {
	if len(b) > 300 {
		return string(b[:300]) + "…"
	}
	return string(b)
}

// Do sends a JSON request and decodes a JSON response into out (if non-nil).
// It is used for index templates and by the query API.
func (c *Client) Do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		switch v := in.(type) {
		case []byte:
			body = bytes.NewReader(v)
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return err
			}
			body = bytes.NewReader(b)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.Username != "" {
		req.SetBasicAuth(c.Username, c.Password)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return &StatusError{Code: resp.StatusCode, Body: truncate(raw)}
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// StatusError is a non-2xx response.
type StatusError struct {
	Code int
	Body string
}

func (e *StatusError) Error() string { return fmt.Sprintf("opensearch status %d: %s", e.Code, e.Body) }

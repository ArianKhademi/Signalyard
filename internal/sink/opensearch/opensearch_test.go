package opensearch

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ArianKhademi/signalyard/internal/decode"
)

// fakeBulk is an in-memory bulk endpoint. failFirst lists IDs that answer 429
// on their first attempt; reject lists IDs answered with a mapping error.
type fakeBulk struct {
	mu        sync.Mutex
	stored    map[string]string
	attempts  map[string]int
	failFirst map[string]bool
	reject    map[string]bool
	requests  int
}

func (f *fakeBulk) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	sc := bufio.NewScanner(r.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	var items []string
	for sc.Scan() {
		var action map[string]struct {
			Index string `json:"_index"`
			ID    string `json:"_id"`
		}
		if err := json.Unmarshal(sc.Bytes(), &action); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		sc.Scan()
		meta, ok := action["create"]
		if !ok {
			http.Error(w, "expected create action", 400)
			return
		}
		key := meta.Index + "/" + meta.ID
		f.attempts[meta.ID]++
		status := 201
		switch {
		case f.reject[meta.ID]:
			items = append(items, `{"create":{"status":400,"error":{"type":"mapper_parsing_exception","reason":"bad"}}}`)
			continue
		case f.failFirst[meta.ID] && f.attempts[meta.ID] == 1:
			status = 429
		case f.stored[key] != "":
			status = 409
		default:
			f.stored[key] = sc.Text()
		}
		items = append(items, fmt.Sprintf(`{"create":{"status":%d}}`, status))
	}
	fmt.Fprintf(w, `{"errors":true,"items":[%s]}`, strings.Join(items, ","))
}

func newFake() *fakeBulk {
	return &fakeBulk{stored: map[string]string{}, attempts: map[string]int{}, failFirst: map[string]bool{}, reject: map[string]bool{}}
}

func docs(ids ...string) []decode.Doc {
	var out []decode.Doc
	for _, id := range ids {
		out = append(out, decode.Doc{Index: "logs-2026.12.07", ID: id, Source: []byte(`{"body":"` + id + `"}`)})
	}
	return out
}

func client(url string) *Client {
	c := New(url)
	c.RetryInitial, c.RetryMax = time.Millisecond, 2*time.Millisecond
	return c
}

func TestBulkDedupeOnRedelivery(t *testing.T) {
	f := newFake()
	srv := httptest.NewServer(f)
	defer srv.Close()
	c := client(srv.URL)

	res, err := c.Write(context.Background(), docs("a", "b", "c"))
	if err != nil || res.Written != 3 || res.Duplicates != 0 {
		t.Fatalf("first write: %+v %v", res, err)
	}
	// Kafka redelivers the same batch plus one new record.
	res, err = c.Write(context.Background(), docs("a", "b", "c", "d"))
	if err != nil || res.Written != 1 || res.Duplicates != 3 {
		t.Fatalf("redelivery: %+v %v", res, err)
	}
	if len(f.stored) != 4 {
		t.Fatalf("stored %d docs, want 4", len(f.stored))
	}
}

func TestBulkRetriesOnlyFailedItems(t *testing.T) {
	f := newFake()
	f.failFirst["b"] = true
	f.reject["c"] = true
	srv := httptest.NewServer(f)
	defer srv.Close()

	res, err := client(srv.URL).Write(context.Background(), docs("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Written != 2 || res.Retries != 1 || res.Dropped["mapper_parsing_exception"] != 1 {
		t.Fatalf("res = %+v", res)
	}
	if f.attempts["a"] != 1 || f.attempts["b"] != 2 {
		t.Fatalf("attempts = %v (only the 429 item should be resent)", f.attempts)
	}
}

func TestBulkRetriesWholeRequestOn503(t *testing.T) {
	f := newFake()
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if n == 1 {
			http.Error(w, "unavailable", 503)
			return
		}
		f.ServeHTTP(w, r)
	}))
	defer srv.Close()
	res, err := client(srv.URL).Write(context.Background(), docs("a", "b"))
	if err != nil || res.Written != 2 || res.Retries != 1 {
		t.Fatalf("res = %+v err = %v", res, err)
	}
}

func TestBulkGivesUpOnlyWhenContextEnds(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "down", 503)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := client(srv.URL).Write(ctx, docs("a"))
	if err == nil {
		t.Fatal("want error")
	}
}

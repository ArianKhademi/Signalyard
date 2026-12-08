package opensearch

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
)

// promotedProps maps the convention resource attributes (docs/conventions.md)
// as keywords. Dotted names are expanded by OpenSearch into objects.
func promotedProps() map[string]any {
	kw := map[string]any{"type": "keyword"}
	return map[string]any{
		"service":    map[string]any{"properties": map[string]any{"name": kw, "version": kw}},
		"deployment": map[string]any{"properties": map[string]any{"environment": kw}},
		"k8s": map[string]any{"properties": map[string]any{
			"namespace": map[string]any{"properties": map[string]any{"name": kw}},
			"pod":       map[string]any{"properties": map[string]any{"name": kw}},
			"container": map[string]any{"properties": map[string]any{"name": kw}},
		}},
		"app":        map[string]any{"properties": map[string]any{"stage": kw}},
		"resource":   map[string]any{"type": "flat_object"},
		"attributes": map[string]any{"type": "flat_object"},
		"scope":      map[string]any{"properties": map[string]any{"name": kw, "version": kw}},
		"loadgen": map[string]any{"properties": map[string]any{
			"run_id": kw,
			"seq":    map[string]any{"type": "long"},
		}},
	}
}

func merge(a, b map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// Settings applied to logs-* and spans-* indices.
type Settings struct {
	Shards          int
	Replicas        int
	RefreshInterval string
	// Codec is the index codec; empty means best_compression.
	Codec string
	// ResourceNotIndexed keeps the full resource map in _source (returned by
	// the query API) without indexing it. The convention attributes are
	// indexed anyway as promoted keyword fields, so this only drops search on
	// the other resource attributes, and saves indexing every resource
	// attribute twice.
	ResourceNotIndexed bool
}

func templates(s Settings) map[string]map[string]any {
	date := map[string]any{"type": "date_nanos"}
	kw := map[string]any{"type": "keyword"}
	settings := map[string]any{
		"number_of_shards":   s.Shards,
		"number_of_replicas": s.Replicas,
		"refresh_interval":   s.RefreshInterval,
		"codec":              cmp.Or(s.Codec, "best_compression"),
	}
	logs := merge(promotedProps(), map[string]any{
		"@timestamp":         date,
		"observed_timestamp": date,
		"trace_id":           kw,
		"span_id":            kw,
		"severity_text":      kw,
		"severity_number":    map[string]any{"type": "byte"},
		"body":               map[string]any{"type": "text"},
	})
	spans := merge(promotedProps(), map[string]any{
		"@timestamp":     date,
		"end_timestamp":  date,
		"duration_ns":    map[string]any{"type": "long"},
		"trace_id":       kw,
		"span_id":        kw,
		"parent_span_id": kw,
		"name":           kw,
		"kind":           kw,
		"status_code":    kw,
		"status_message": map[string]any{"type": "text"},
		"events":         map[string]any{"type": "object", "enabled": false},
	})
	if s.ResourceNotIndexed {
		for _, p := range []map[string]any{logs, spans} {
			p["resource"] = map[string]any{"type": "object", "enabled": false}
		}
	}
	mk := func(pattern string, props map[string]any) map[string]any {
		return map[string]any{
			"index_patterns": []string{pattern},
			"priority":       100,
			"template": map[string]any{
				"settings": settings,
				"mappings": map[string]any{"dynamic": false, "properties": props},
			},
		}
	}
	return map[string]map[string]any{
		"signalyard-logs":  mk("logs-*", logs),
		"signalyard-spans": mk("spans-*", spans),
	}
}

// EnsureTemplates installs (or replaces) the composable index templates for
// logs-* and spans-*. Mappings are strict about the convention fields and use
// flat_object for arbitrary resource and record attributes, so unbounded
// attribute keys cannot cause a mapping explosion.
func (c *Client) EnsureTemplates(ctx context.Context, s Settings) error {
	for name, body := range templates(s) {
		if err := c.Do(ctx, http.MethodPut, "/_index_template/"+name, body, nil); err != nil {
			return fmt.Errorf("put template %s: %w", name, err)
		}
	}
	return nil
}

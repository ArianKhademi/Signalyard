package opensearch

import "testing"

func TestTemplatesCodecAndResourceIndexing(t *testing.T) {
	props := func(tpl map[string]any) map[string]any {
		return tpl["template"].(map[string]any)["mappings"].(map[string]any)["properties"].(map[string]any)
	}
	settings := func(tpl map[string]any) map[string]any {
		return tpl["template"].(map[string]any)["settings"].(map[string]any)
	}

	def := templates(Settings{Shards: 1, RefreshInterval: "1s"})
	for name, tpl := range def {
		if got := settings(tpl)["codec"]; got != "default" {
			t.Errorf("%s: default codec %v", name, got)
		}
		if got := props(tpl)["resource"].(map[string]any)["type"]; got != "flat_object" {
			t.Errorf("%s: resource mapped as %v by default", name, got)
		}
	}

	lean := templates(Settings{Shards: 1, RefreshInterval: "1s", Codec: "best_compression", ResourceNotIndexed: true})
	for name, tpl := range lean {
		if got := settings(tpl)["codec"]; got != "best_compression" {
			t.Errorf("%s: codec %v", name, got)
		}
		r := props(tpl)["resource"].(map[string]any)
		if r["enabled"] != false {
			t.Errorf("%s: resource still indexed: %v", name, r)
		}
		// The promoted convention fields stay indexed.
		if _, ok := props(tpl)["service"]; !ok {
			t.Errorf("%s: promoted service.* fields missing", name)
		}
		if _, ok := props(tpl)["attributes"]; !ok {
			t.Errorf("%s: attributes mapping missing", name)
		}
	}
}

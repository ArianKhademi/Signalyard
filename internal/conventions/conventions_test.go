package conventions

import "testing"

func TestEveryResourceAttrHasALabel(t *testing.T) {
	for _, a := range ResourceAttrs {
		if _, ok := LabelFor(a); !ok {
			t.Errorf("no label for %q", a)
		}
	}
	if len(attrToLabel) != len(ResourceAttrs) {
		t.Fatalf("attrToLabel has %d entries, ResourceAttrs %d", len(attrToLabel), len(ResourceAttrs))
	}
}

func TestLabelMapping(t *testing.T) {
	want := map[string]string{
		"service.name":           "service_name",
		"deployment.environment": "deployment_environment",
		"k8s.namespace.name":     "k8s_namespace",
		"k8s.pod.name":           "k8s_pod",
		"app.stage":              "app_stage",
	}
	for a, l := range want {
		got, _ := LabelFor(a)
		if got != l {
			t.Errorf("LabelFor(%q) = %q, want %q", a, got, l)
		}
	}
}

func TestSanitize(t *testing.T) {
	cases := map[string]string{
		"http.route": "http_route",
		"a-b/c":      "a_b_c",
		"9lives":     "_9lives",
		"ok_name":    "ok_name",
		"":           "_",
		"üñí":        "______",
	}
	for in, want := range cases {
		if got := SanitizeLabelName(in); got != want {
			t.Errorf("SanitizeLabelName(%q) = %q, want %q", in, got, want)
		}
	}
	if got := SanitizeMetricName("rpc:server.duration"); got != "rpc:server_duration" {
		t.Errorf("SanitizeMetricName = %q", got)
	}
}

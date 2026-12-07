// Package conventions holds the attribute and label names shared by Pagerlane,
// Signalyard and Rigforge. See docs/conventions.md. Nothing else in this
// repository should spell these names out.
package conventions

import "strings"

// OpenTelemetry resource attributes.
const (
	AttrServiceName           = "service.name"
	AttrServiceVersion        = "service.version"
	AttrDeploymentEnvironment = "deployment.environment"
	AttrK8sNamespace          = "k8s.namespace.name"
	AttrK8sPod                = "k8s.pod.name"
	AttrK8sContainer          = "k8s.container.name"
	AttrStage                 = "app.stage"
)

// Prometheus label names, 1:1 with the resource attributes above.
const (
	LabelServiceName           = "service_name"
	LabelServiceVersion        = "service_version"
	LabelDeploymentEnvironment = "deployment_environment"
	LabelK8sNamespace          = "k8s_namespace"
	LabelK8sPod                = "k8s_pod"
	LabelK8sContainer          = "k8s_container"
	LabelStage                 = "app_stage"
)

// Pipeline stage values for app.stage.
const (
	StageLoadgen       = "loadgen"
	StageEdgeCollector = "edge-collector"
	StageKafka         = "kafka"
	StageConsumer      = "consumer"
	StageStorage       = "storage"
	StageQueryAPI      = "query-api"
)

// Log field names for the JSON log format.
const (
	LogTraceID      = "trace_id"
	LogSpanID       = "span_id"
	LogSeverityText = "severity_text"
	LogBody         = "body"
	LogTimestamp    = "timestamp"
)

// ResourceAttrs lists the promoted resource attributes in a fixed order.
var ResourceAttrs = []string{
	AttrServiceName,
	AttrServiceVersion,
	AttrDeploymentEnvironment,
	AttrK8sNamespace,
	AttrK8sPod,
	AttrK8sContainer,
	AttrStage,
}

var attrToLabel = map[string]string{
	AttrServiceName:           LabelServiceName,
	AttrServiceVersion:        LabelServiceVersion,
	AttrDeploymentEnvironment: LabelDeploymentEnvironment,
	AttrK8sNamespace:          LabelK8sNamespace,
	AttrK8sPod:                LabelK8sPod,
	AttrK8sContainer:          LabelK8sContainer,
	AttrStage:                 LabelStage,
}

// LabelFor returns the Prometheus label for a promoted resource attribute.
func LabelFor(attr string) (string, bool) {
	l, ok := attrToLabel[attr]
	return l, ok
}

// SanitizeLabelName turns an attribute key into a valid Prometheus label name:
// every character outside [a-zA-Z0-9_] becomes '_', and a leading digit gets a
// '_' prefix. Promoted resource attributes must go through LabelFor instead.
func SanitizeLabelName(s string) string {
	if s == "" {
		return "_"
	}
	var b strings.Builder
	b.Grow(len(s) + 1)
	if s[0] >= '0' && s[0] <= '9' {
		b.WriteByte('_')
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// SanitizeMetricName is SanitizeLabelName that also allows ':'.
func SanitizeMetricName(s string) string {
	if s == "" {
		return "_"
	}
	var b strings.Builder
	b.Grow(len(s) + 1)
	if s[0] >= '0' && s[0] <= '9' {
		b.WriteByte('_')
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == ':' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

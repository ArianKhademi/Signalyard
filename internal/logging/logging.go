// Package logging writes JSON logs in the shared format from
// docs/conventions.md: every line carries timestamp, severity_text, body,
// service.name, trace_id and span_id.
package logging

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/ArianKhademi/signalyard/internal/conventions"
)

type traceKey struct{}

type traceIDs struct{ traceID, spanID string }

// WithTrace returns a context whose log lines carry the given trace and span IDs.
func WithTrace(ctx context.Context, traceID, spanID string) context.Context {
	return context.WithValue(ctx, traceKey{}, traceIDs{traceID, spanID})
}

// New returns a JSON logger for service. level is one of debug, info, warn, error.
func New(service, level string) *slog.Logger {
	return NewWriter(os.Stdout, service, level)
}

// NewWriter is New with an explicit output.
func NewWriter(w io.Writer, service, level string) *slog.Logger {
	var lv slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lv = slog.LevelDebug
	case "warn":
		lv = slog.LevelWarn
	case "error":
		lv = slog.LevelError
	default:
		lv = slog.LevelInfo
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: lv,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case slog.TimeKey:
				a.Key = conventions.LogTimestamp
			case slog.LevelKey:
				a.Key = conventions.LogSeverityText
				a.Value = slog.StringValue(severity(a.Value.Any().(slog.Level)))
			case slog.MessageKey:
				a.Key = conventions.LogBody
			}
			return a
		},
	})
	return slog.New(&traceHandler{Handler: h}).With(conventions.AttrServiceName, service)
}

func severity(l slog.Level) string {
	switch {
	case l >= slog.LevelError:
		return "ERROR"
	case l >= slog.LevelWarn:
		return "WARN"
	case l >= slog.LevelInfo:
		return "INFO"
	default:
		return "DEBUG"
	}
}

// traceHandler adds trace_id and span_id to every record (empty when unset).
type traceHandler struct{ slog.Handler }

func (h *traceHandler) Handle(ctx context.Context, r slog.Record) error {
	ids, _ := ctx.Value(traceKey{}).(traceIDs)
	r.AddAttrs(slog.String(conventions.LogTraceID, ids.traceID), slog.String(conventions.LogSpanID, ids.spanID))
	return h.Handler.Handle(ctx, r)
}

func (h *traceHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return &traceHandler{h.Handler.WithAttrs(as)}
}

func (h *traceHandler) WithGroup(name string) slog.Handler {
	return &traceHandler{h.Handler.WithGroup(name)}
}

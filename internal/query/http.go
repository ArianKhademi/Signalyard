package query

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ArianKhademi/signalyard/internal/conventions"
	"github.com/prometheus/client_golang/prometheus"
)

// MaxWindow bounds a correlation window.
const MaxWindow = 24 * time.Hour

// Handler serves the v1 API.
type Handler struct {
	Svc      *Service
	Log      *slog.Logger
	Spec     []byte
	TracePad time.Duration
	duration *prometheus.HistogramVec
	now      func() time.Time
}

// NewHandler builds the API handler and registers its metrics.
func NewHandler(svc *Service, spec []byte, log *slog.Logger, reg prometheus.Registerer) *Handler {
	h := &Handler{Svc: svc, Spec: spec, Log: log, TracePad: 5 * time.Minute, now: time.Now}
	h.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "signalyard_queryapi_request_duration_seconds",
		Help:    "Query API request duration.",
		Buckets: prometheus.ExponentialBuckets(0.005, 2, 12),
	}, []string{"route", "code"})
	if reg != nil {
		reg.MustRegister(h.duration)
	}
	return h
}

// Routes returns the mux.
func (h *Handler) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/correlate", h.timed("/v1/correlate", h.correlate))
	mux.HandleFunc("GET /v1/traces/{trace_id}", h.timed("/v1/traces/{trace_id}", h.trace))
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		w.Write(h.Spec)
	})
	return mux
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (s *statusWriter) WriteHeader(c int) { s.code = c; s.ResponseWriter.WriteHeader(c) }

func (h *Handler) timed(route string, f http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: 200}
		f(sw, r)
		h.duration.WithLabelValues(route, strconv.Itoa(sw.code)).Observe(time.Since(start).Seconds())
	}
}

type apiError struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func badRequest(w http.ResponseWriter, msg string) {
	writeJSON(w, http.StatusBadRequest, apiError{Error: msg})
}

// ParseTime accepts RFC 3339 or Unix seconds (with optional fraction).
func ParseTime(s string) (time.Time, error) {
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		sec := int64(f)
		return time.Unix(sec, int64((f-float64(sec))*1e9)).UTC(), nil
	}
	return time.Parse(time.RFC3339Nano, s)
}

func parseLimits(r *http.Request) (Limits, error) {
	lim := DefaultLimits
	for name, dst := range map[string]*int{"limit.traces": &lim.Traces, "limit.spans": &lim.Spans, "limit.logs": &lim.Logs, "limit.series": &lim.Series} {
		v := r.URL.Query().Get(name)
		if v == "" {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n > 10000 {
			return lim, errors.New(name + " must be an integer between 0 and 10000")
		}
		*dst = n
	}
	return lim, nil
}

func (h *Handler) correlate(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	service := strings.TrimSpace(q.Get(conventions.AttrServiceName))
	if service == "" {
		badRequest(w, "service.name is required")
		return
	}
	end := h.now().UTC()
	start := end.Add(-15 * time.Minute)
	var err error
	if v := q.Get("end"); v != "" {
		if end, err = ParseTime(v); err != nil {
			badRequest(w, "end must be RFC 3339 or Unix seconds")
			return
		}
		if q.Get("start") == "" {
			start = end.Add(-15 * time.Minute)
		}
	}
	if v := q.Get("start"); v != "" {
		if start, err = ParseTime(v); err != nil {
			badRequest(w, "start must be RFC 3339 or Unix seconds")
			return
		}
	}
	if !start.Before(end) {
		badRequest(w, "start must be before end")
		return
	}
	if end.Sub(start) > MaxWindow {
		badRequest(w, "window must be at most 24h")
		return
	}
	lim, err := parseLimits(r)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	resp, err := h.Svc.ByService(r.Context(), service, start, end, lim)
	h.respond(w, resp, err)
}

func (h *Handler) trace(w http.ResponseWriter, r *http.Request) {
	id := strings.ToLower(r.PathValue("trace_id"))
	if !ValidTraceID(id) {
		badRequest(w, "trace_id must be 32 hex characters")
		return
	}
	lim, err := parseLimits(r)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	resp, err := h.Svc.ByTrace(r.Context(), id, h.TracePad, lim)
	h.respond(w, resp, err)
}

func (h *Handler) respond(w http.ResponseWriter, resp *Response, err error) {
	if errors.Is(err, ErrAllBackendsFailed) {
		h.Log.Warn("query failed", "warnings", resp.Warnings)
		writeJSON(w, http.StatusBadGateway, resp)
		return
	}
	if resp.Partial {
		h.Log.Warn("partial response", "warnings", resp.Warnings)
	}
	writeJSON(w, http.StatusOK, resp)
}

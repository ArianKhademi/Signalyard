// Command queryapi serves the correlation query API (see api/openapi.yaml).
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ArianKhademi/signalyard/api"
	"github.com/ArianKhademi/signalyard/internal/admin"
	"github.com/ArianKhademi/signalyard/internal/env"
	"github.com/ArianKhademi/signalyard/internal/logging"
	"github.com/ArianKhademi/signalyard/internal/query"
	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
)

func main() {
	log := logging.New("signalyard-queryapi", env.String("LOG_LEVEL", "info"))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	osc := opensearch.New(env.String("OPENSEARCH_URL", "http://localhost:9200"))
	osc.Username, osc.Password = env.String("OPENSEARCH_USERNAME", ""), env.String("OPENSEARCH_PASSWORD", "")
	osc.HTTP.Timeout = 20 * time.Second
	svc := &query.Service{OS: osc, Prom: query.NewPromClient(env.String("PROMETHEUS_URL", "http://localhost:9090"))}

	reg := admin.NewRegistry()
	h := query.NewHandler(svc, api.OpenAPI, log, reg)
	h.TracePad = env.Duration("TRACE_METRICS_PAD", 5*time.Minute)

	go func() {
		ready := func(ctx context.Context) error { return osc.Do(ctx, http.MethodGet, "/_cluster/health", nil, nil) }
		if err := admin.Serve(ctx, env.String("ADMIN_ADDR", ":9464"), admin.Mux(reg, ready)); err != nil {
			log.Error("admin server", "err", err)
		}
	}()
	addr := env.String("LISTEN_ADDR", ":8080")
	srv := &http.Server{Addr: addr, Handler: h.Routes(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 60 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("server", "err", err)
		os.Exit(1)
	}
}

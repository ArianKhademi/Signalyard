// Command consumer reads one OTLP signal from Kafka and writes it to storage:
// logs and traces to OpenSearch, metrics to Prometheus remote write.
//
// Configuration is by environment variable; see README.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ArianKhademi/signalyard/internal/admin"
	"github.com/ArianKhademi/signalyard/internal/consumer"
	"github.com/ArianKhademi/signalyard/internal/decode"
	"github.com/ArianKhademi/signalyard/internal/env"
	"github.com/ArianKhademi/signalyard/internal/logging"
	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
	"github.com/ArianKhademi/signalyard/internal/sink/promrw"
)

const serviceName = "signalyard-consumer"

func main() {
	log := logging.New(serviceName, env.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	sig := env.String("SIGNAL", "")
	if sig != "logs" && sig != "traces" && sig != "metrics" {
		return fmt.Errorf("SIGNAL must be logs, traces or metrics, got %q", sig)
	}
	log = log.With("signal", sig)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := admin.NewRegistry()
	m := consumer.NewMetrics(reg)

	// Serve health and metrics before anything that can block on
	// dependencies, so liveness probes pass while OpenSearch or Kafka start.
	var ready atomic.Pointer[consumer.Consumer]
	go func() {
		readyz := func(ctx context.Context) error {
			c := ready.Load()
			if c == nil {
				return errors.New("starting")
			}
			return c.Ping(ctx)
		}
		if err := admin.Serve(ctx, env.String("ADMIN_ADDR", ":9464"), admin.Mux(reg, readyz)); err != nil {
			log.Error("admin server", "err", err)
		}
	}()

	var proc consumer.Processor
	switch sig {
	case "logs", "traces":
		osc := opensearch.New(env.String("OPENSEARCH_URL", "http://localhost:9200"))
		osc.Username, osc.Password = env.String("OPENSEARCH_USERNAME", ""), env.String("OPENSEARCH_PASSWORD", "")
		if err := ensureTemplates(ctx, osc, log); err != nil {
			return err
		}
		dec := decode.Logs
		if sig == "traces" {
			dec = decode.Spans
		}
		proc = &consumer.DocProcessor{
			Signal:      sig,
			Decode:      dec,
			Writer:      osc,
			ChunkSize:   env.Int("BULK_DOCS", 2000),
			Concurrency: env.Int("BULK_CONCURRENCY", 4),
			Metrics:     m,
			Log:         log,
		}
	case "metrics":
		proc = &consumer.MetricsProcessor{
			Writer:  promrw.New(env.String("PROMETHEUS_WRITE_URL", "http://localhost:9090/api/v1/write")),
			Shards:  env.Int("REMOTE_WRITE_SHARDS", 4),
			Metrics: m,
			Log:     log,
		}
	}

	c, err := consumer.New(consumer.Config{
		Brokers:  env.List("KAFKA_BROKERS", []string{"localhost:9092"}),
		Group:    env.String("KAFKA_GROUP", "signalyard-"+sig),
		Topic:    env.String("KAFKA_TOPIC", "otlp-"+sig),
		Signal:   sig,
		ClientID: env.String("POD_NAME", serviceName+"-"+sig),
		// 64 records per poll lets a consumer that fell behind catch up with
		// large batches; 16 (tried after the OOM below) capped catch-up and
		// left 50k ev/s runs behind for good.
		MaxPollRecords: env.Int("MAX_POLL_RECORDS", 64),
		// Bounded prefetch: see consumer.Config. With 8 MiB per partition and
		// no limit on buffered fetches, a consumer that fell behind was
		// OOM-killed at its 256 MiB limit
		// (docs/results/broker-kill-investigation.md).
		FetchMaxBytes:          int32(env.Int("FETCH_MAX_BYTES", 4<<20)),
		FetchMaxPartitionBytes: int32(env.Int("FETCH_MAX_PARTITION_BYTES", 1<<20)),
		MaxConcurrentFetches:   env.Int("MAX_CONCURRENT_FETCHES", 2),
		FetchMaxWait:           env.Duration("FETCH_MAX_WAIT", 250*time.Millisecond),
		ShutdownGrace:          env.Duration("SHUTDOWN_GRACE", 20*time.Second),
		// 6 s is the brokers' group.min.session.timeout.ms. Against 10 s it
		// cut kill-consumer p99 at 20k from 8.9 s to 5.1 s (median of 3),
		// with no rebalances in six 50k baselines (docs/results/README.md).
		SessionTimeout:    env.Duration("SESSION_TIMEOUT", 6*time.Second),
		HeartbeatInterval: env.Duration("HEARTBEAT_INTERVAL", time.Second),
	}, proc, m, log)
	if err != nil {
		return err
	}

	ready.Store(c)
	log.Info("consuming")
	err = c.Run(ctx)
	log.Info("stopped")
	return err
}

// ensureTemplates retries until OpenSearch is reachable, so the consumer can
// start before storage is ready.
func ensureTemplates(ctx context.Context, c *opensearch.Client, log *slog.Logger) error {
	s := opensearch.Settings{
		Shards:          env.Int("OPENSEARCH_SHARDS", 1),
		Replicas:        env.Int("OPENSEARCH_REPLICAS", 0),
		RefreshInterval: env.String("OPENSEARCH_REFRESH_INTERVAL", "1s"),
		// best_compression beat LZ4 ("default") in 3 of 3 alternating pairs
		// at 40k on a clean host (p99 median 1,714 vs 5,228 ms), although
		// LZ4 used less OpenSearch CPU (docs/results/README.md).
		Codec: env.String("OPENSEARCH_CODEC", "best_compression"),
		// "false" keeps resource in _source only; see opensearch.Settings.
		ResourceNotIndexed: env.String("OPENSEARCH_RESOURCE_INDEXED", "true") == "false",
	}
	for {
		err := c.EnsureTemplates(ctx, s)
		if err == nil {
			return nil
		}
		log.Warn("waiting for OpenSearch", "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}

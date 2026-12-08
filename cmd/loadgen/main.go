// Command loadgen sends a configurable mix of OTLP logs, spans and metrics to
// a Collector, each event carrying a sequence number and emit timestamp;
// measures emit-to-queryable latency with probes while it runs; then waits for
// the pipeline to drain and counts loss and duplicates exactly. It writes a
// JSON report.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ArianKhademi/signalyard/internal/loadgen"
	"github.com/ArianKhademi/signalyard/internal/logging"
	"github.com/ArianKhademi/signalyard/internal/sink/opensearch"
)

type report struct {
	RunID        string                          `json:"run_id"`
	Scenario     string                          `json:"scenario"`
	StartedAt    time.Time                       `json:"started_at"`
	LoadEndedAt  time.Time                       `json:"load_ended_at"`
	Config       map[string]any                  `json:"config"`
	Load         loadgen.Stats                   `json:"load"`
	AckedPerSec  float64                         `json:"acked_events_per_sec"`
	DrainSeconds float64                         `json:"drain_seconds"`
	Signals      map[string]loadgen.SignalResult `json:"signals"`
	Totals       totals                          `json:"totals"`
	Generator    map[string]string               `json:"generator_host"`
	VerifyErrors []string                        `json:"verify_errors,omitempty"`
}

type totals struct {
	Acked      int64 `json:"acked"`
	Failed     int64 `json:"failed"`
	Missing    int64 `json:"missing"`
	Duplicates int64 `json:"duplicates"`
}

func parseMix(s string) (map[string]float64, error) {
	m := map[string]float64{}
	sum := 0.0
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return nil, fmt.Errorf("bad mix entry %q", part)
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f < 0 {
			return nil, fmt.Errorf("bad mix weight %q", part)
		}
		if k != loadgen.Logs && k != loadgen.Traces && k != loadgen.Metrics {
			return nil, fmt.Errorf("unknown signal %q", k)
		}
		m[k] = f
		sum += f
	}
	if sum == 0 {
		return nil, fmt.Errorf("mix sums to 0")
	}
	for k := range m {
		m[k] /= sum
	}
	return m, nil
}

func main() {
	var (
		endpoint = flag.String("endpoint", "localhost:4317", "Collector OTLP/gRPC endpoint")
		rate     = flag.Int("rate", 10000, "target events per second (all signals)")
		duration = flag.Duration("duration", time.Minute, "load phase duration")
		mixFlag  = flag.String("mix", "logs=0.4,traces=0.4,metrics=0.2", "signal mix weights")
		batch    = flag.Int("batch", 500, "events per OTLP request")
		workers  = flag.Int("workers", 64, "concurrent senders")
		conns    = flag.Int("conns", 4, "gRPC connections")
		series   = flag.Int("metric-series", 2000, "distinct metric series")
		osURL    = flag.String("opensearch", "http://localhost:9200", "OpenSearch URL (probes and verification)")
		promURL  = flag.String("prometheus", "http://localhost:9090", "Prometheus URL (probes and verification)")
		// Probing costs OpenSearch a search per signal per interval (a terms
		// filter over the pending probes, then a fetch of the hits). The
		// defaults are 25/s and 100 ms (earlier: 100/s and 50 ms). At these
		// defaults probe searches took 0.5-0.9% of OpenSearch's indexing time
		// during the load in the clean-host runs (docs/results); the earlier
		// settings' per-run cost was not measured.
		probeRate     = flag.Float64("probe-rate", 25, "latency probes per second per signal")
		probeInterval = flag.Duration("probe-interval", 100*time.Millisecond, "how often pending probes are looked up")
		drainTimeout  = flag.Duration("drain-timeout", 5*time.Minute, "max wait for storage to catch up after load")
		giveUp        = flag.Duration("give-up", 2*time.Minute, "stop retrying one OTLP request after this long")
		scenario      = flag.String("scenario", "baseline", "scenario name for the report")
		envName       = flag.String("env", "loadtest", "deployment.environment of generated telemetry")
		out           = flag.String("out", "", "write the JSON report here (default stdout)")
		verify        = flag.Bool("verify", true, "verify loss and duplicates after the run")
		probeCSV      = flag.String("probe-csv", "", "write every latency probe (signal, emit, seen, latency) to this CSV")
	)
	flag.Parse()
	log := logging.New("signalyard-loadgen", "info")
	mix, err := parseMix(*mixFlag)
	if err != nil {
		log.Error("invalid -mix", "err", err)
		os.Exit(2)
	}
	if mix[loadgen.Metrics] > 0 && *series < *workers {
		log.Error("-metric-series must be >= -workers so every worker owns a series")
		os.Exit(2)
	}
	runID := fmt.Sprintf("%s-%d", *scenario, time.Now().Unix())
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	osc := opensearch.New(*osURL)
	every := map[string]int64{}
	for sig, w := range mix {
		if w > 0 {
			every[sig] = max(1, int64(math.Round(float64(*rate)*w / *probeRate)))
		}
	}
	ledger := loadgen.NewLedger()
	prober := loadgen.NewProber(osc, *promURL, runID, every, log)
	prober.Interval = *probeInterval
	gen, err := loadgen.NewGenerator(loadgen.Config{
		Endpoint: *endpoint, Rate: *rate, Duration: *duration, Mix: mix, Batch: *batch,
		Workers: *workers, Connections: *conns, MetricSeries: *series, RunID: runID,
		Environment: *envName, GiveUpAfter: *giveUp,
	}, ledger, prober, log)
	if err != nil {
		log.Error("dial", "err", err)
		os.Exit(1)
	}
	defer gen.Close()

	probeCtx, stopProbes := context.WithCancel(ctx)
	probesDone := make(chan struct{})
	go func() { prober.Run(probeCtx); close(probesDone) }()

	rep := report{
		RunID: runID, Scenario: *scenario, StartedAt: time.Now().UTC(),
		Config: map[string]any{
			"endpoint": *endpoint, "rate": *rate, "duration_s": duration.Seconds(), "mix": mix,
			"batch": *batch, "workers": *workers, "connections": *conns, "metric_series": *series,
			"probe_every": every, "probe_interval_ms": prober.Interval.Milliseconds(),
		},
		Generator: map[string]string{"goos": runtime.GOOS, "goarch": runtime.GOARCH, "num_cpu": strconv.Itoa(runtime.NumCPU())},
		Signals:   map[string]loadgen.SignalResult{},
	}
	log.Info("load starting", "run_id", runID, "rate", *rate, "duration", duration.String(), "mix", *mixFlag)

	progress := time.NewTicker(5 * time.Second)
	loadDone := make(chan loadgen.Stats)
	go func() { loadDone <- gen.Run(ctx) }()
	var st loadgen.Stats
	last, lastT := int64(0), time.Now()
wait:
	for {
		select {
		case st = <-loadDone:
			break wait
		case <-progress.C:
			total := ledger.Acked(loadgen.Logs) + ledger.Acked(loadgen.Traces) + ledger.Acked(loadgen.Metrics)
			now := time.Now()
			log.Info("progress", "acked", ledger.String(), "acked_per_sec", int(float64(total-last)/now.Sub(lastT).Seconds()), "probes_pending", prober.Pending())
			last, lastT = total, now
		}
	}
	progress.Stop()
	rep.LoadEndedAt = time.Now().UTC()
	rep.Load = st
	var sigs []string
	for _, s := range loadgen.AllSignals {
		if mix[s] > 0 {
			sigs = append(sigs, s)
			rep.Totals.Acked += ledger.Acked(s)
			rep.Totals.Failed += ledger.Failed(s)
		}
	}
	rep.AckedPerSec = float64(rep.Totals.Acked) / st.Seconds
	log.Info("load finished", "acked", ledger.String(), "acked_per_sec", int(rep.AckedPerSec), "retries", st.Retries, "failed_requests", st.FailedRequests)

	if *verify {
		v := loadgen.NewVerifier(osc, *promURL, runID, ledger)
		// Drain: wait until storage has everything acknowledged (or stops
		// changing), and let outstanding probes resolve.
		d := v.WaitDrained(ctx, sigs, 60*time.Second, *drainTimeout)
		rep.DrainSeconds = d.Seconds()
		for prober.Pending() > 0 && time.Since(rep.LoadEndedAt) < *drainTimeout {
			time.Sleep(200 * time.Millisecond)
		}
		log.Info("drained", "seconds", int(d.Seconds()))
		for _, s := range sigs {
			var r loadgen.SignalResult
			var err error
			if s == loadgen.Metrics {
				r, err = v.VerifyMetrics(ctx)
			} else {
				r, err = v.VerifyDocs(ctx, s)
			}
			if err != nil {
				rep.VerifyErrors = append(rep.VerifyErrors, fmt.Sprintf("%s: %v", s, err))
				log.Error("verify failed", "signal", s, "err", err)
				// A partial scan must not read as "nothing missing".
				r.Missing, r.Duplicates = -1, -1
			} else {
				r.Verified = true
			}
			r.Latency = prober.Latency(s)
			rep.Signals[s] = r
			if r.Verified {
				rep.Totals.Missing += r.Missing
				rep.Totals.Duplicates += r.Duplicates
			}
		}
	}
	stopProbes()
	<-probesDone
	if !*verify {
		for _, s := range sigs {
			rep.Signals[s] = loadgen.SignalResult{Acked: ledger.Acked(s), Failed: ledger.Failed(s), Latency: prober.Latency(s)}
		}
	}

	if *probeCSV != "" {
		if err := writeProbes(*probeCSV, prober.Samples()); err != nil {
			log.Error("write probes", "err", err)
		}
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	if *out == "" {
		fmt.Println(string(b))
	} else if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
		log.Error("write report", "err", err)
		os.Exit(1)
	}
	for _, s := range sigs {
		r := rep.Signals[s]
		log.Info("result", "signal", s, "acked", r.Acked, "missing", r.Missing, "duplicates", r.Duplicates,
			"p50_ms", r.Latency.P50, "p95_ms", r.Latency.P95, "p99_ms", r.Latency.P99, "probes", r.Latency.Probes, "timeouts", r.Latency.Timeouts)
	}
}

func writeProbes(path string, samples []loadgen.ProbeSample) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	fmt.Fprintln(w, "signal,emit_unix_ms,seen_unix_ms,latency_ms")
	for _, s := range samples {
		fmt.Fprintf(w, "%s,%d,%d,%.1f\n", s.Signal, s.Emit.UnixMilli(), s.Seen.UnixMilli(), float64(s.Seen.Sub(s.Emit).Microseconds())/1000)
	}
	return w.Flush()
}

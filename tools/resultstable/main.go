// Command resultstable prints a Markdown results table from harness run
// directories (each holding the report.json loadgen wrote).
//
//	go run ./tools/resultstable results/runs/*
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type latency struct {
	Probes     int     `json:"probes"`
	Timeouts   int     `json:"timeouts"`
	P50        float64 `json:"p50_ms"`
	P95        float64 `json:"p95_ms"`
	P99        float64 `json:"p99_ms"`
	Max        float64 `json:"max_ms"`
	CensoredAt float64 `json:"censored_at_ms"`
}

type signal struct {
	Acked      int64   `json:"acked"`
	Missing    int64   `json:"missing"`
	Duplicates int64   `json:"duplicates"`
	Verified   *bool   `json:"verified"`
	Latency    latency `json:"latency"`
}

type report struct {
	Scenario string         `json:"scenario"`
	Config   map[string]any `json:"config"`
	Load     struct {
		Retries        int64   `json:"retries"`
		FailedRequests int64   `json:"failed_requests"`
		Seconds        float64 `json:"seconds"`
	} `json:"load"`
	AckedPerSec  float64           `json:"acked_events_per_sec"`
	DrainSeconds float64           `json:"drain_seconds"`
	Signals      map[string]signal `json:"signals"`
	Totals       struct {
		Acked      int64 `json:"acked"`
		Failed     int64 `json:"failed"`
		Missing    int64 `json:"missing"`
		Duplicates int64 `json:"duplicates"`
	} `json:"totals"`
	VerifyErrors []string `json:"verify_errors"`
}

func ms(v, censoredAt float64) string {
	s := fmt.Sprintf("%.0f", v)
	if censoredAt > 0 && v >= censoredAt {
		s = "≥" + s
	}
	return s
}

func main() {
	fmt.Println("| Run | Scenario | Target ev/s | Acked ev/s | Events acked | p50 / p95 / p99 ms (worst signal) | p99 ms logs / traces / metrics | Missing | Duplicates | Probe timeouts | OTLP retries | Drain s |")
	fmt.Println("|---|---|---:|---:|---:|---|---|---:|---:|---:|---:|---:|")
	for _, dir := range os.Args[1:] {
		b, err := os.ReadFile(filepath.Join(dir, "report.json"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			continue
		}
		var r report
		if err := json.Unmarshal(b, &r); err != nil {
			fmt.Fprintln(os.Stderr, dir, err)
			continue
		}
		var worst latency
		var p99s []string
		timeouts := 0
		for _, s := range []string{"logs", "traces", "metrics"} {
			sig, ok := r.Signals[s]
			if !ok {
				p99s = append(p99s, "–")
				continue
			}
			l := sig.Latency
			timeouts += l.Timeouts
			p99s = append(p99s, ms(l.P99, l.CensoredAt))
			if l.P50 > worst.P50 {
				worst.P50 = l.P50
			}
			if l.P95 > worst.P95 {
				worst.P95 = l.P95
			}
			if l.P99 > worst.P99 {
				worst.P99 = l.P99
			}
			if l.CensoredAt > 0 {
				worst.CensoredAt = l.CensoredAt
			}
		}
		missing, dups := fmt.Sprint(r.Totals.Missing), fmt.Sprint(r.Totals.Duplicates)
		if len(r.VerifyErrors) > 0 {
			missing, dups = "not verified", "not verified"
		}
		if r.Totals.Failed > 0 {
			missing += fmt.Sprintf(" (+%d unacked)", r.Totals.Failed)
		}
		fmt.Printf("| %s | %s | %v | %.0f | %d | %s / %s / %s | %s | %s | %s | %d | %d | %.0f |\n",
			filepath.Base(dir), r.Scenario, r.Config["rate"], r.AckedPerSec, r.Totals.Acked,
			ms(worst.P50, worst.CensoredAt), ms(worst.P95, worst.CensoredAt), ms(worst.P99, worst.CensoredAt),
			strings.Join(p99s, " / "), missing, dups, timeouts, r.Load.Retries, r.DrainSeconds)
	}
}

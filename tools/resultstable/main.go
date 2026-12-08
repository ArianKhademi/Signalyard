// Command resultstable prints a Markdown results table from harness run
// directories (each holding the report.json loadgen wrote).
//
//	go run ./tools/resultstable results/runs/*
//	go run ./tools/resultstable -summary results/runs/*
//
// -summary groups runs by their directory name without the timestamp
// (scenario-rate[-label]) and prints, per group, the median and the min-max
// spread of throughput and worst-signal latency, and the summed missing and
// duplicate counts.
//
// Runs whose host-verdict.txt says host-contaminated (the macOS host was
// swapping the Docker VM's memory; see scripts/harness/host-verdict.sh) are
// left out of both tables, with a note on stderr. -include-contaminated keeps
// them.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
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

type row struct {
	dir      string
	r        report
	worst    latency
	verified bool
}

func load(dir string) (row, error) {
	b, err := os.ReadFile(filepath.Join(dir, "report.json"))
	if err != nil {
		return row{}, err
	}
	var r report
	if err := json.Unmarshal(b, &r); err != nil {
		return row{}, fmt.Errorf("%s: %w", dir, err)
	}
	out := row{dir: dir, r: r, verified: len(r.VerifyErrors) == 0}
	for _, s := range []string{"logs", "traces", "metrics"} {
		sig, ok := r.Signals[s]
		if !ok {
			continue
		}
		l := sig.Latency
		out.worst.P50 = max(out.worst.P50, l.P50)
		out.worst.P95 = max(out.worst.P95, l.P95)
		out.worst.P99 = max(out.worst.P99, l.P99)
		out.worst.Timeouts += l.Timeouts
		if l.CensoredAt > 0 {
			out.worst.CensoredAt = l.CensoredAt
		}
	}
	return out, nil
}

var tsPrefix = regexp.MustCompile(`^\d{8}T\d{6}Z-`)

func median(v []float64) float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// stat prints "median (min-max)" for a group, marking censored values.
func stat(v []float64, censoredAt float64) string {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	m := ms(median(s), censoredAt)
	if len(s) == 1 {
		return m
	}
	return fmt.Sprintf("%s (%s–%s)", m, ms(s[0], censoredAt), ms(s[len(s)-1], censoredAt))
}

func summary(dirs []string) {
	groups := map[string][]row{}
	var order []string
	for _, d := range dirs {
		r, err := load(d)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			continue
		}
		k := tsPrefix.ReplaceAllString(filepath.Base(d), "")
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r)
	}
	fmt.Println("| Runs | Scenario | Target ev/s | n | Acked ev/s median (min–max) | p50 ms | p95 ms | p99 ms | Missing | Duplicates | Probe timeouts | Drain s median (min–max) |")
	fmt.Println("|---|---|---:|---:|---|---|---|---|---:|---:|---:|---|")
	for _, k := range order {
		rs := groups[k]
		var acked, p50, p95, p99, drain []float64
		var missing, dups, timeouts int64
		censored, verified := 0.0, true
		for _, r := range rs {
			acked = append(acked, r.r.AckedPerSec)
			p50 = append(p50, r.worst.P50)
			p95 = append(p95, r.worst.P95)
			p99 = append(p99, r.worst.P99)
			drain = append(drain, r.r.DrainSeconds)
			missing += r.r.Totals.Missing
			dups += r.r.Totals.Duplicates
			timeouts += int64(r.worst.Timeouts)
			censored = max(censored, r.worst.CensoredAt)
			verified = verified && r.verified
		}
		ma, du := fmt.Sprint(missing), fmt.Sprint(dups)
		if !verified {
			ma, du = "not verified", "not verified"
		}
		fmt.Printf("| %s | %s | %v | %d | %s | %s | %s | %s | %s | %s | %d | %s |\n",
			k, rs[0].r.Scenario, rs[0].r.Config["rate"], len(rs), stat(acked, 0),
			stat(p50, censored), stat(p95, censored), stat(p99, censored), ma, du, timeouts, stat(drain, 0))
	}
}

// hostContaminated reports whether the run's host-verdict.txt marks it.
func hostContaminated(dir string) bool {
	b, err := os.ReadFile(filepath.Join(dir, "host-verdict.txt"))
	return err == nil && strings.HasPrefix(string(b), "host-contaminated")
}

// cleanRuns drops host-contaminated runs unless include is set.
func cleanRuns(dirs []string, include bool) []string {
	var out []string
	for _, d := range dirs {
		if !include && hostContaminated(d) {
			fmt.Fprintf(os.Stderr, "skipping host-contaminated run %s\n", d)
			continue
		}
		out = append(out, d)
	}
	return out
}

func main() {
	sum := flag.Bool("summary", false, "group runs and print medians and spread")
	incl := flag.Bool("include-contaminated", false, "keep runs marked host-contaminated")
	flag.Parse()
	dirs := cleanRuns(flag.Args(), *incl)
	if *sum {
		summary(dirs)
		return
	}
	fmt.Println("| Run | Scenario | Target ev/s | Acked ev/s | Events acked | p50 / p95 / p99 ms (worst signal) | p99 ms logs / traces / metrics | Missing | Duplicates | Probe timeouts | OTLP retries | Drain s |")
	fmt.Println("|---|---|---:|---:|---:|---|---|---:|---:|---:|---:|---:|")
	for _, dir := range dirs {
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

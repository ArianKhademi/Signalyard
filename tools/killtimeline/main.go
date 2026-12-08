// Command killtimeline lines up everything a TIMELINE=1 chaos run recorded
// around the fault, in 5-second buckets relative to the fault time:
//
//   - worst probe latency by emit time, per signal (probes.csv[.gz]);
//   - summed consumer-group lag in Kafka records, per group (kafkawatch.jsonl);
//   - leader and ISR changes, group state changes (kafkawatch.jsonl);
//   - OpenSearch documents indexed per second, the write thread pool queue
//     and merges running (opensearch.csv);
//   - node CPU pressure (node.csv);
//   - Collector exporter queue size and consumer items written per second
//     (prom/*.json).
//
// It also prints the event list (leader changes, ISR shrink and expand, group
// transitions, broker ready) and the catch-up time: from the fault until the
// last 5-second emit bucket whose worst probe latency is over 2 s, and until
// summed lag is back to its pre-fault maximum for good.
//
//	go run ./tools/killtimeline results/runs/<run>
package main

import (
	"bufio"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const bucket = 5 * time.Second

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: killtimeline RUN_DIR")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "killtimeline:", err)
		os.Exit(1)
	}
}

type series map[int]float64 // bucket index -> value

func (s series) max(b int, v float64) {
	if old, ok := s[b]; !ok || v > old {
		s[b] = v
	}
}

func run(dir string) error {
	fault, loadStart, loadEnd, ready, err := readTimeline(filepath.Join(dir, "timeline.log"))
	if err != nil {
		return err
	}
	day := fault.Truncate(24 * time.Hour)
	bk := func(t time.Time) int { return int(math.Floor(float64(t.Sub(fault)) / float64(bucket))) }

	cols := map[string]series{}
	col := func(name string) series {
		if cols[name] == nil {
			cols[name] = series{}
		}
		return cols[name]
	}

	// Probes: worst latency by emit bucket.
	if err := eachCSV(dir, "probes.csv", func(rec map[string]string) {
		emit, _ := strconv.ParseInt(rec["emit_unix_ms"], 10, 64)
		lat, _ := strconv.ParseFloat(rec["latency_ms"], 64)
		col("p_"+rec["signal"]).max(bk(time.UnixMilli(emit)), lat/1000)
	}); err != nil {
		return err
	}

	// kafkawatch: lag per group (sum over partitions, per sample time), events.
	var events []string
	lagAt := map[string]map[time.Time]float64{}
	if f, err := openRun(dir, "kafkawatch.jsonl"); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var e map[string]any
			if json.Unmarshal(sc.Bytes(), &e) != nil {
				continue
			}
			t, err := time.Parse("2006-01-02T15:04:05.000Z", fmt.Sprint(e["t"]))
			if err != nil {
				continue
			}
			rel := t.Sub(fault).Seconds()
			switch e["kind"] {
			case "lag":
				g := fmt.Sprint(e["group"])
				if lagAt[g] == nil {
					lagAt[g] = map[time.Time]float64{}
				}
				lag, _ := e["lag"].(float64)
				lagAt[g][t.Truncate(time.Second)] += lag
			case "leader":
				events = append(events, fmt.Sprintf("%+7.1fs leader %s/%v %v->%v epoch %v%s", rel, e["topic"], e["partition"],
					e["from"], e["to"], e["epoch"], optMs(e, "leaderless_ms", " (leaderless %v ms)")))
				col("leader_changes")[bk(t)]++
			case "isr":
				events = append(events, fmt.Sprintf("%+7.1fs isr %s/%v %v -> %v", rel, e["topic"], e["partition"], e["from"], e["to"]))
				col("isr_changes")[bk(t)]++
			case "group":
				events = append(events, fmt.Sprintf("%+7.1fs group %v %v -> %v", rel, e["group"], e["from"], e["to"]))
			case "error":
				col("watch_errors")[bk(t)]++
			}
		}
		f.Close()
	}
	preLag, lastHigh := 0.0, time.Time{}
	for g, at := range lagAt {
		short := strings.TrimPrefix(g, "signalyard-")
		for t, v := range at {
			col("lag_"+short).max(bk(t), v)
		}
	}
	// Total lag over time, for the lag-based catch-up time.
	total := map[time.Time]float64{}
	for _, at := range lagAt {
		for t, v := range at {
			total[t] += v
		}
	}
	var ts []time.Time
	for t := range total {
		ts = append(ts, t)
	}
	sort.Slice(ts, func(i, j int) bool { return ts[i].Before(ts[j]) })
	for _, t := range ts {
		if t.Before(fault) {
			preLag = math.Max(preLag, total[t])
		}
	}
	for _, t := range ts {
		if t.After(fault) && total[t] > preLag {
			lastHigh = t
		}
	}

	// OpenSearch: docs indexed per second and write queue.
	var prevTotal float64
	var prevT time.Time
	_ = eachCSV(dir, "opensearch.csv", func(rec map[string]string) {
		t, err := time.Parse("15:04:05.000", rec["time"])
		if err != nil {
			return
		}
		t = day.Add(time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute +
			time.Duration(t.Second())*time.Second + time.Duration(t.Nanosecond()))
		q, _ := strconv.ParseFloat(rec["write_queue"], 64)
		col("os_queue").max(bk(t), q)
		if mc, err := strconv.ParseFloat(rec["merges_current"], 64); err == nil {
			col("os_merges").max(bk(t), mc)
		}
		tot, _ := strconv.ParseFloat(rec["index_total"], 64)
		if !prevT.IsZero() && t.After(prevT) {
			col("os_docs_s").max(bk(t), (tot-prevTotal)/t.Sub(prevT).Seconds())
		}
		prevTotal, prevT = tot, t
	})

	// Node CPU pressure.
	_ = eachCSV(dir, "node.csv", func(rec map[string]string) {
		t, err := time.Parse("15:04:05", rec["time"])
		if err != nil {
			return
		}
		t = day.Add(time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute + time.Duration(t.Second())*time.Second)
		v, _ := strconv.ParseFloat(rec["cpu_some"], 64)
		col("cpu_psi").max(bk(t), v)
	})

	// Prometheus range queries.
	promCol(dir, "otelcol_queue_size", "", func(_ map[string]string, t time.Time, v float64) {
		col("col_queue").max(bk(t), v)
	})
	written := map[int]map[string]float64{}
	promCol(dir, "consumer_written_rate", "signal", func(m map[string]string, t time.Time, v float64) {
		b := bk(t)
		if written[b] == nil {
			written[b] = map[string]float64{}
		}
		written[b][m["signal"]] = math.Max(written[b][m["signal"]], v)
	})
	for b, m := range written {
		col("written_s")[b] = m["logs"] + m["traces"] + m["metrics"]
	}

	// Catch-up by probes: the last bucket after the fault whose worst latency
	// is over 2 s.
	lastSlow := math.Inf(-1)
	for _, s := range []string{"p_logs", "p_traces", "p_metrics"} {
		for b, v := range cols[s] {
			if b >= 0 && v > 2 && float64(b) > lastSlow {
				lastSlow = float64(b)
			}
		}
	}

	fmt.Printf("# %s\n\n", filepath.Base(dir))
	fmt.Printf("fault at %s (load started %+.1fs, ended %+.1fs relative to it)\n", fault.Format("15:04:05.000"),
		loadStart.Sub(fault).Seconds(), loadEnd.Sub(fault).Seconds())
	if !ready.IsZero() {
		fmt.Printf("broker ready again at %+.1fs\n", ready.Sub(fault).Seconds())
	}
	lastEmit := math.Inf(-1)
	for _, s := range []string{"p_logs", "p_traces", "p_metrics"} {
		for b := range cols[s] {
			lastEmit = math.Max(lastEmit, float64(b))
		}
	}
	switch {
	case !math.IsInf(lastSlow, -1) && lastSlow >= lastEmit:
		fmt.Printf("catch-up (probes): not caught up while the load ran: the last emit bucket (%+.0fs) still had a probe over 2 s\n", lastEmit*bucket.Seconds())
	case !math.IsInf(lastSlow, -1):
		fmt.Printf("catch-up (probes): events emitted from %+.0fs on were all queryable within 2 s\n", (lastSlow+1)*bucket.Seconds())
	default:
		fmt.Println("catch-up (probes): no 5 s emit bucket after the fault had a probe over 2 s")
	}
	if !lastHigh.IsZero() {
		fmt.Printf("catch-up (lag): summed consumer lag back to its pre-fault max (%.0f records) for good at %+.1fs\n", preLag, lastHigh.Sub(fault).Seconds()+1)
	}
	fmt.Println()

	names := []string{"p_logs", "p_traces", "p_metrics", "lag_logs", "lag_traces", "lag_metrics", "leader_changes", "isr_changes",
		"os_docs_s", "os_queue", "os_merges", "written_s", "col_queue", "cpu_psi"}
	heads := []string{"worst probe s logs", "traces", "metrics", "lag rec logs", "traces", "metrics", "leader chg", "ISR chg",
		"OS docs/s", "OS write queue", "OS merges running", "written items/s", "Collector queue", "node CPU PSI %"}
	fmt.Println("| t (s from fault) | " + strings.Join(heads, " | ") + " |")
	fmt.Println("|---:|" + strings.Repeat("---:|", len(heads)))
	lo, hi := bk(loadStart)-1, bk(loadEnd)+2
	for b := lo; b <= hi; b++ {
		var cells []string
		for _, n := range names {
			v, ok := cols[n][b]
			switch {
			case !ok:
				cells = append(cells, "")
			case strings.HasPrefix(n, "p_") || n == "cpu_psi":
				cells = append(cells, fmt.Sprintf("%.1f", v))
			default:
				cells = append(cells, fmt.Sprintf("%.0f", v))
			}
		}
		fmt.Printf("| %+d | %s |\n", b*int(bucket.Seconds()), strings.Join(cells, " | "))
	}
	fmt.Print("\n## Kafka events\n\n")
	fmt.Println("```")
	for _, e := range events {
		fmt.Println(e)
	}
	fmt.Println("```")
	return nil
}

func optMs(e map[string]any, k, format string) string {
	if v, ok := e[k]; ok {
		return fmt.Sprintf(format, v)
	}
	return ""
}

func readTimeline(path string) (fault, start, end, ready time.Time, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		t, perr := time.Parse("2006-01-02T15:04:05.000Z", f[0])
		if perr != nil {
			continue
		}
		switch {
		case f[1] == "load.start":
			start = t
		case f[1] == "load.done":
			end = t
		case f[1] == "chaos.fault" && fault.IsZero():
			fault = t
		case f[1] == "chaos.recovered" && ready.IsZero():
			ready = t
		}
	}
	if fault.IsZero() {
		err = fmt.Errorf("%s: no chaos.fault event", path)
	}
	return
}

// openRun opens dir/name, or dir/name.gz decompressed (docs/results keeps
// the bulky files of a run gzipped).
func openRun(dir, name string) (io.ReadCloser, error) {
	f, err := os.Open(filepath.Join(dir, name))
	if err == nil {
		return f, nil
	}
	g, gerr := os.Open(filepath.Join(dir, name+".gz"))
	if gerr != nil {
		return nil, err
	}
	z, zerr := gzip.NewReader(g)
	if zerr != nil {
		g.Close()
		return nil, zerr
	}
	return struct {
		io.Reader
		io.Closer
	}{z, g}, nil
}

func eachCSV(dir, name string, fn func(map[string]string)) error {
	r, err := openRun(dir, name)
	if err != nil {
		return err
	}
	defer r.Close()
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	head, err := cr.Read()
	if err != nil {
		return err
	}
	for {
		rec, err := cr.Read()
		if err != nil {
			break
		}
		m := map[string]string{}
		for i, h := range head {
			if i < len(rec) {
				m[h] = rec[i]
			}
		}
		fn(m)
	}
	return nil
}

func promCol(dir, name, _ string, fn func(map[string]string, time.Time, float64)) {
	r, err := openRun(filepath.Join(dir, "prom"), name+".json")
	if err != nil {
		return
	}
	b, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		return
	}
	var resp struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][2]any          `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(b, &resp) != nil {
		return
	}
	for _, r := range resp.Data.Result {
		for _, v := range r.Values {
			ts, _ := v[0].(float64)
			s, _ := v[1].(string)
			f, err := strconv.ParseFloat(s, 64)
			if err != nil || math.IsNaN(f) {
				continue
			}
			fn(r.Metric, time.Unix(0, int64(ts*1e9)).UTC(), f)
		}
	}
}

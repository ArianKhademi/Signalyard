// Command podcpu turns a run's pods-cpu.csv (cumulative cgroup CPU time per
// pod, sampled every 5 s) into CPU cores used per pod per interval, with pod
// names from pod-uids.txt. It prints the pods' average over the run and a
// row per interval with the top consumers, so a CPU spike in node.csv can be
// pinned to the pod that caused it.
//
//	go run ./tools/podcpu results/runs/<run> [TOP]
package main

import (
	"bufio"
	"compress/gzip"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var podHash = regexp.MustCompile(`-[a-z0-9]{8,10}-[a-z0-9]{5}$|-[a-z0-9]{5}$`)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: podcpu RUN_DIR [TOP]")
		os.Exit(2)
	}
	dir, top := os.Args[1], 4
	if len(os.Args) > 2 {
		top, _ = strconv.Atoi(os.Args[2])
	}
	names := map[string]string{}
	if f, err := os.Open(filepath.Join(dir, "pod-uids.txt")); err == nil {
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			if f := strings.Fields(sc.Text()); len(f) == 2 {
				names[f[0]] = f[1]
			}
		}
		f.Close()
	}
	var r io.Reader
	f, err := os.Open(filepath.Join(dir, "pods-cpu.csv"))
	if err != nil {
		// docs/results keeps it gzipped.
		g, gerr := os.Open(filepath.Join(dir, "pods-cpu.csv.gz"))
		if gerr != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		f = g
		if r, err = gzip.NewReader(g); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	} else {
		r = f
	}
	recs, err := csv.NewReader(r).ReadAll()
	f.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	type sample struct {
		t     time.Time
		usage float64
	}
	byPod := map[string][]sample{}
	var times []string
	seen := map[string]bool{}
	for _, r := range recs[1:] {
		if len(r) != 3 {
			continue
		}
		t, err := time.Parse("15:04:05", r[0])
		u, err2 := strconv.ParseFloat(r[2], 64)
		if err != nil || err2 != nil {
			continue
		}
		name := names[r[1]]
		if strings.HasPrefix(r[1], "_") {
			name = r[1]
		}
		if name == "" {
			name = "uid:" + r[1][:min(8, len(r[1]))]
		}
		// Key by UID: a pod recreated under the same name (a killed broker)
		// is a new cgroup with its own counter.
		key := name
		if !strings.HasPrefix(r[1], "_") {
			key = name + " [" + r[1][:min(4, len(r[1]))] + "]"
		}
		byPod[key] = append(byPod[key], sample{t, u})
		if !seen[r[0]] {
			seen[r[0]] = true
			times = append(times, r[0])
		}
	}
	// cores[time][pod]
	cores := map[string]map[string]float64{}
	avg := map[string]float64{}
	for pod, s := range byPod {
		var busy, span float64
		for i := 1; i < len(s); i++ {
			dt := s[i].t.Sub(s[i-1].t).Seconds()
			if dt <= 0 {
				continue
			}
			c := (s[i].usage - s[i-1].usage) / 1e6 / dt
			if c < 0 { // pod restarted: new cgroup
				continue
			}
			k := s[i].t.Format("15:04:05")
			if cores[k] == nil {
				cores[k] = map[string]float64{}
			}
			cores[k][pod] = c
			busy += c * dt
			span += dt
		}
		if span > 0 {
			avg[pod] = busy / span
		}
	}
	pods := make([]string, 0, len(avg))
	for p := range avg {
		pods = append(pods, p)
	}
	sort.Slice(pods, func(i, j int) bool { return avg[pods[i]] > avg[pods[j]] })
	fmt.Println("average cores over the run:")
	for _, p := range pods {
		if avg[p] >= 0.05 {
			fmt.Printf("  %-45s %5.2f\n", podHash.ReplaceAllString(p, ""), avg[p])
		}
	}
	fmt.Printf("\n| time | total cores | top %d pods (cores) |\n|---|---:|---|\n", top)
	for _, k := range times {
		m := cores[k]
		if m == nil {
			continue
		}
		var ps []string
		total := 0.0
		for p, c := range m {
			ps = append(ps, p)
			total += c
		}
		sort.Slice(ps, func(i, j int) bool { return m[ps[i]] > m[ps[j]] })
		var cells []string
		for _, p := range ps[:min(top, len(ps))] {
			cells = append(cells, fmt.Sprintf("%s %.2f", podHash.ReplaceAllString(p, ""), m[p]))
		}
		fmt.Printf("| %s | %.2f | %s |\n", k, total, strings.Join(cells, ", "))
	}
}

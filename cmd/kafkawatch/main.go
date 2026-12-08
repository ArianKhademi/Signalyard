// Command kafkawatch records what Kafka is doing during a chaos run, as JSON
// lines on stdout:
//
//   - "leader": a partition's leader or leader epoch changed (and how long it
//     had no leader in the metadata);
//   - "isr": a partition's in-sync replica set changed;
//   - "group": a consumer group's state or generation changed (a rebalance);
//   - "lag": every LAG_INTERVAL, the high watermark, committed offset and lag
//     of every partition of every watched group.
//
// It only reads metadata and offsets; it does not join any group. The harness
// runs it in the cluster for the length of a run (scripts/harness/run.sh,
// KAFKAWATCH=1).
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ArianKhademi/signalyard/internal/env"
)

type tp struct {
	topic string
	part  int32
}

type partState struct {
	leader int32
	epoch  int32
	isr    string
	noLead time.Time
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "kafkawatch:", err)
		os.Exit(1)
	}
}

func run() error {
	brokers := strings.Split(env.String("KAFKA_BROKERS", "signalyard-kafka-bootstrap:9092"), ",")
	topics := strings.Split(env.String("TOPICS", "otlp-logs,otlp-traces,otlp-metrics"), ",")
	groups := strings.Split(env.String("GROUPS", "signalyard-logs,signalyard-traces,signalyard-metrics"), ",")
	metaEvery := env.Duration("META_INTERVAL", 250*time.Millisecond)
	lagEvery := env.Duration("LAG_INTERVAL", time.Second)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("kafkawatch"),
		kgo.RequestTimeoutOverhead(2*time.Second), kgo.RetryTimeout(2*time.Second))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	enc := json.NewEncoder(os.Stdout)
	emit := func(kind string, fields map[string]any) {
		fields["t"] = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
		fields["kind"] = kind
		_ = enc.Encode(fields)
	}

	parts := map[tp]*partState{}
	groupState := map[string]string{}
	metaTick := time.NewTicker(metaEvery)
	lagTick := time.NewTicker(lagEvery)
	defer metaTick.Stop()
	defer lagTick.Stop()
	emit("start", map[string]any{"topics": topics, "groups": groups})

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-metaTick.C:
			mctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			md, err := adm.Metadata(mctx, topics...)
			cancel()
			if err != nil {
				emit("error", map[string]any{"op": "metadata", "err": err.Error()})
				continue
			}
			now := time.Now()
			for _, t := range md.Topics.Sorted() {
				for _, p := range t.Partitions.Sorted() {
					isr := fmt.Sprint(sorted(p.ISR))
					k := tp{t.Topic, p.Partition}
					s, seen := parts[k]
					if !seen {
						parts[k] = &partState{leader: p.Leader, epoch: p.LeaderEpoch, isr: isr}
						continue
					}
					if p.Leader != s.leader || p.LeaderEpoch != s.epoch {
						f := map[string]any{"topic": t.Topic, "partition": p.Partition,
							"from": s.leader, "to": p.Leader, "epoch": p.LeaderEpoch}
						if p.Leader < 0 && s.noLead.IsZero() {
							s.noLead = now
						}
						if p.Leader >= 0 && !s.noLead.IsZero() {
							f["leaderless_ms"] = now.Sub(s.noLead).Milliseconds()
							s.noLead = time.Time{}
						}
						emit("leader", f)
						s.leader, s.epoch = p.Leader, p.LeaderEpoch
					}
					if isr != s.isr {
						emit("isr", map[string]any{"topic": t.Topic, "partition": p.Partition,
							"from": s.isr, "to": isr})
						s.isr = isr
					}
				}
			}
		case <-lagTick.C:
			lctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			dg, err := adm.DescribeGroups(lctx, groups...)
			if err == nil {
				for _, g := range dg.Sorted() {
					desc := fmt.Sprintf("%s/%d", g.State, len(g.Members))
					if groupState[g.Group] != desc {
						emit("group", map[string]any{"group": g.Group, "from": groupState[g.Group],
							"to": desc, "state": g.State, "members": len(g.Members)})
						groupState[g.Group] = desc
					}
				}
			} else {
				emit("error", map[string]any{"op": "describe_groups", "err": err.Error()})
			}
			lags, err := adm.Lag(lctx, groups...)
			cancel()
			if err != nil {
				emit("error", map[string]any{"op": "lag", "err": err.Error()})
				continue
			}
			for _, g := range groups {
				gl, ok := lags[g]
				if !ok || gl.Error() != nil {
					continue
				}
				for _, l := range gl.Lag.Sorted() {
					f := map[string]any{"group": g, "topic": l.Topic, "partition": l.Partition,
						"end": l.End.Offset, "committed": l.Commit.At, "lag": l.Lag}
					if l.Err != nil {
						f["err"] = l.Err.Error()
					}
					emit("lag", f)
				}
			}
		}
	}
}

func sorted(s []int32) []int32 {
	out := append([]int32(nil), s...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

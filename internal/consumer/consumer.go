// Package consumer runs an at-least-once Kafka consumer group that hands each
// polled batch to a Processor and commits offsets only after the batch is
// durably written. Combined with deterministic document IDs (and Prometheus'
// one-sample-per-timestamp rule) a redelivered batch never duplicates data.
package consumer

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Config configures one consumer.
type Config struct {
	Brokers  []string
	Group    string
	Topic    string
	Signal   string
	ClientID string
	// MaxPollRecords caps Kafka records per batch. Each record is one OTLP
	// export request, typically thousands of items.
	MaxPollRecords int
	// FetchMaxWait bounds how long the broker holds a fetch waiting for data.
	FetchMaxWait time.Duration
	// FetchMaxBytes, FetchMaxPartitionBytes and MaxConcurrentFetches bound
	// what the client prefetches. franz-go keeps fetched records
	// decompressed until they are polled, so when the consumer falls behind
	// the buffer fills to roughly MaxConcurrentFetches x FetchMaxBytes x the
	// compression ratio (about 6.6x for OTLP logs with lz4).
	FetchMaxBytes          int32
	FetchMaxPartitionBytes int32
	MaxConcurrentFetches   int
	// ShutdownGrace is how long an in-flight batch may keep writing after
	// shutdown starts before it is abandoned (and redelivered elsewhere).
	ShutdownGrace time.Duration
	// SessionTimeout is how quickly the group notices a crashed member.
	SessionTimeout time.Duration
	// HeartbeatInterval should stay at most a third of SessionTimeout.
	HeartbeatInterval time.Duration
	// LagInterval is how often the lag gauge is refreshed from the brokers.
	LagInterval time.Duration
}

// Consumer is a running group member.
type Consumer struct {
	cfg  Config
	proc Processor
	m    *Metrics
	log  *slog.Logger
	cl   *kgo.Client
}

// New creates the Kafka client. It does not start consuming.
func New(cfg Config, proc Processor, m *Metrics, log *slog.Logger) (*Consumer, error) {
	if cfg.MaxPollRecords <= 0 {
		cfg.MaxPollRecords = 64
	}
	if cfg.FetchMaxBytes <= 0 {
		cfg.FetchMaxBytes = 4 << 20
	}
	if cfg.FetchMaxPartitionBytes <= 0 {
		cfg.FetchMaxPartitionBytes = 1 << 20
	}
	if cfg.MaxConcurrentFetches <= 0 {
		cfg.MaxConcurrentFetches = 2
	}
	if cfg.FetchMaxWait <= 0 {
		cfg.FetchMaxWait = 250 * time.Millisecond
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = 20 * time.Second
	}
	if cfg.LagInterval <= 0 {
		cfg.LagInterval = 5 * time.Second
	}
	if cfg.SessionTimeout <= 0 {
		cfg.SessionTimeout = 6 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = time.Second
	}
	m.Init(cfg.Signal)
	c := &Consumer{cfg: cfg, proc: proc, m: m, log: log}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(cfg.FetchMaxWait),
		kgo.FetchMaxBytes(cfg.FetchMaxBytes),
		kgo.FetchMaxPartitionBytes(cfg.FetchMaxPartitionBytes),
		kgo.MaxConcurrentFetches(cfg.MaxConcurrentFetches),
		kgo.SessionTimeout(cfg.SessionTimeout),
		kgo.HeartbeatInterval(cfg.HeartbeatInterval),
		kgo.OnPartitionsRevoked(c.onLost("revoked")),
		kgo.OnPartitionsLost(c.onLost("lost")),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, a map[string][]int32) {
			log.Info("partitions assigned", "partitions", a)
		}),
	}
	if cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(cfg.ClientID))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	c.cl = cl
	return c, nil
}

func (c *Consumer) onLost(what string) func(context.Context, *kgo.Client, map[string][]int32) {
	return func(_ context.Context, _ *kgo.Client, ps map[string][]int32) {
		c.log.Info("partitions "+what, "partitions", ps)
		for topic, parts := range ps {
			for _, p := range parts {
				c.m.Lag.DeleteLabelValues(c.cfg.Signal, topic, strconv.Itoa(int(p)))
			}
		}
	}
}

// reportLag refreshes the lag gauge every LagInterval: for each partition
// this member owns, the partition's end offset minus the group's committed
// offset, as the brokers report them. (An earlier version used the high
// watermark carried by each fetch response; franz-go prefetches, so when the
// consumer fell behind the records it polled came from fetches tens of
// seconds old and the gauge read near zero while the group was hundreds of
// records behind. See docs/results/broker-kill-investigation.md.)
func (c *Consumer) reportLag(ctx context.Context) {
	adm := kadm.NewClient(c.cl)
	t := time.NewTicker(c.cfg.LagInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		member, _ := c.cl.GroupMetadata()
		if member == "" {
			continue
		}
		lctx, cancel := context.WithTimeout(ctx, c.cfg.LagInterval)
		lags, err := adm.Lag(lctx, c.cfg.Group)
		cancel()
		if err != nil {
			continue
		}
		gl, ok := lags[c.cfg.Group]
		if !ok || gl.Error() != nil {
			continue
		}
		for _, l := range gl.Lag.Sorted() {
			if l.Member == nil || l.Member.MemberID != member || l.Err != nil {
				continue
			}
			c.m.Lag.WithLabelValues(c.cfg.Signal, l.Topic, strconv.Itoa(int(l.Partition))).Set(float64(max(l.Lag, 0)))
		}
	}
}

// Ping checks broker connectivity (used by readiness).
func (c *Consumer) Ping(ctx context.Context) error { return c.cl.Ping(ctx) }

// Run consumes until ctx is cancelled. On cancellation it stops polling,
// lets the in-flight batch finish for up to ShutdownGrace, commits it, and
// leaves the group.
func (c *Consumer) Run(ctx context.Context) error {
	// Writes use their own context so a SIGTERM does not abort a batch that is
	// about to finish; it is cancelled ShutdownGrace after ctx.
	wctx, wcancel := context.WithCancel(context.WithoutCancel(ctx))
	defer wcancel()
	go func() {
		<-ctx.Done()
		t := time.NewTimer(c.cfg.ShutdownGrace)
		defer t.Stop()
		select {
		case <-t.C:
			wcancel()
		case <-wctx.Done():
		}
	}()
	defer c.cl.Close() // leaves the group
	go c.reportLag(ctx)

	sig := c.cfg.Signal
	for {
		fetches := c.cl.PollRecords(ctx, c.cfg.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			c.cl.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			c.m.FetchErrors.WithLabelValues(sig).Inc()
			c.log.Warn("fetch error", "kafka.topic", topic, "kafka.partition", p, "err", err)
		})
		recs := fetches.Records()
		if len(recs) == 0 {
			c.cl.AllowRebalance()
			continue
		}
		c.m.InFlight.WithLabelValues(sig).Set(1)
		err := c.proc.Process(wctx, recs)
		c.m.InFlight.WithLabelValues(sig).Set(0)
		if err != nil {
			// Only happens when the write context ended (shutdown grace
			// expired). Do not commit: the batch is redelivered to whoever
			// owns these partitions next.
			c.log.Warn("batch abandoned without commit", "records", len(recs), "err", err)
			c.cl.AllowRebalance()
			return nil
		}
		if err := c.cl.CommitRecords(wctx, recs...); err != nil {
			c.m.CommitErrors.WithLabelValues(sig).Inc()
			c.log.Warn("commit failed; batch will be redelivered", "records", len(recs), "err", err)
		}
		c.cl.AllowRebalance()
	}
}

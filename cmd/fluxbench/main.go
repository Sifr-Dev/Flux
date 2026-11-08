// Command fluxbench measures Flux over TCP. It starts a broker in-process,
// runs producer/consumer/latency workloads and writes a JSON report.
//
// The harness intentionally measures the broker plus the Go client on the same
// machine; it is not a multi-host or replicated-cluster benchmark.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Sifr-Dev/Flux/internal/broker"
	"github.com/Sifr-Dev/Flux/internal/client"
	"github.com/Sifr-Dev/Flux/internal/storage"
)

type meta struct {
	Date       string `json:"date"`
	Host       string `json:"host"`
	CPU        string `json:"cpu"`
	Cores      int    `json:"cores"`
	MemoryGiB  int    `json:"memory_gib"`
	Kernel     string `json:"kernel"`
	Disk       string `json:"disk"`
	Filesystem string `json:"data_filesystem"`
	GoVersion  string `json:"go_version"`
	Commit     string `json:"commit"`
	Broker     string `json:"broker_version"`
}

type result struct {
	Name    string         `json:"name"`
	Kind    string         `json:"kind"`
	Params  map[string]any `json:"params"`
	Metrics map[string]any `json:"metrics"`
}

type report struct {
	Meta        meta     `json:"meta"`
	Methodology []string `json:"methodology"`
	Limitations []string `json:"limitations"`
	Results     []result `json:"results"`
}

type harness struct {
	dataDir string
	broker  *broker.Broker
	client  *client.Client
	report  *report
	fsync   string
}

func main() {
	dataDir := flag.String("data-dir", "", "data directory (default: temp)")
	out := flag.String("out", "benchmarks/results.json", "JSON output path")
	fsync := flag.String("fsync", "never", "broker fsync policy")
	scale := flag.Float64("scale", 1.0, "workload scale factor")
	flag.Parse()

	dir := *dataDir
	if dir == "" {
		// /tmp is commonly tmpfs; use a disk-backed temp directory so fsync
		// measurements mean something.
		base := os.Getenv("FLUXBENCH_DIR")
		if base == "" {
			base = "/var/tmp"
		}
		d, err := os.MkdirTemp(base, "fluxbench-*")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		dir = d
	}
	cfg := broker.DefaultConfig(dir)
	cfg.Listen = "127.0.0.1:0"
	cfg.Storage.Fsync = storage.FsyncPolicy(*fsync)
	b, err := broker.Start(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchmark broker:", err)
		os.Exit(1)
	}
	defer b.Close()
	c, err := client.New(client.Config{
		Brokers: []string{b.Addr()}, ClientID: "fluxbench",
		DialTimeout: 5 * time.Second, RequestTimeout: 60 * time.Second, PoolSize: 32,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchmark client:", err)
		os.Exit(1)
	}
	defer c.Close()

	h := &harness{dataDir: dir, broker: b, client: c, report: &report{}, fsync: *fsync}
	h.report.Meta = h.collectMeta()
	h.report.Meta.Filesystem = filesystemType(dir)
	h.report.Methodology = methodology()
	h.report.Limitations = limitations()

	ctx := context.Background()
	fmt.Printf("fluxbench: broker=%s data=%s fsync=%s\n", b.Addr(), dir, *fsync)
	h.throughputSuite(ctx, *scale)
	h.latencySuite(ctx, 2000)
	h.endToEndSuite(ctx, 5*time.Second, 200)
	h.consumerSuite(ctx, 200_000)

	if *fsync == "never" {
		h.fsyncSuite(ctx, dir)
	}

	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(h.report, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %s (%d results)\n", *out, len(h.report.Results))
	printSummary(h.report.Results)
}

func methodology() []string {
	return []string{
		"Single host: the broker and every client run on the same machine and communicate over loopback TCP, with one broker node and no replication.",
		"Hardware, kernel, Go version, commit and the data filesystem are recorded in meta; results are specific to this host, dataset and build.",
		"Each produce-throughput case uses a fresh topic. Payloads are fixed-size ASCII bytes with no key; the stored record count is verified with ListOffsets after Flush.",
		"Producer throughput is wall time from the first Send to the final Flush acknowledgement, divided by the acknowledged record count; acks=1 unless a case says otherwise.",
		"Consumer throughput reads every record back from offset 0 with one direct consumer per partition, max wait 100 ms and an 8 MiB fetch limit.",
		"Produce latency sends exactly one record per Produce request (batch size 1), acks=1, after 200 discarded warmup records; percentiles are nearest-rank over the samples.",
		"End-to-end latency embeds a UnixNano timestamp in the first 8 payload bytes at the producer and subtracts it at the consumer; the consumer polls continuously.",
		"fsync=always uses a second broker instance in the same process with a separate data directory; every append waits for both the segment and index fsync. The other cases use the primary broker (fsync=never by default).",
		"The fsync=always throughput case stores 20,000 records while the non-fsync control in the throughput suite stores 200,000; compare rates, not totals.",
		"No Apache Kafka comparison is included because Kafka was not run on this host.",
	}
}

func limitations() []string {
	return []string{
		"All traffic is loopback TCP on one machine; broker and clients share CPU, memory and the page cache.",
		"The bundled producer is synchronous per flush and performs no retries; it is not a tuned production Kafka producer.",
		"Records are uncompressed. Flux rejects compressed batches, so compression throughput is not measured.",
		"fsync=never acknowledges data held in the OS page cache. Those numbers measure throughput, not durability.",
		"fsync=always fsyncs once per batch, not once per record, because the client batches records before sending.",
		"Only a single broker participates. Replication, leader election and multi-node fan-out are not implemented and are not measured.",
		"Benchmark data is written below /var/tmp (or --data-dir) and the harness does not delete it.",
		"Percentiles come from one run and are not confidence intervals; run-to-run variance can be large on a shared host.",
	}
}

func (h *harness) collectMeta() meta {
	m := meta{
		Date:      time.Now().UTC().Format(time.RFC3339),
		Host:      hostname(),
		Cores:     runtime.NumCPU(),
		GoVersion: runtime.Version(),
		Commit:    vcsRevision(),
		Broker:    "flux 1.0.0",
	}
	m.CPU = cpuModel()
	m.MemoryGiB = memGiB()
	if b, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		m.Kernel = strings.TrimSpace(string(b))
	}
	m.Disk = diskModels()
	return m
}

func hostname() string {
	h, _ := os.Hostname()
	return h
}

func cpuModel() string {
	b, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "model name") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return "unknown"
}

func memGiB() int {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "MemTotal:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				kb, _ := strconv.Atoi(f[1])
				return kb / (1024 * 1024)
			}
		}
	}
	return 0
}

func diskModels() string {
	entries, err := os.ReadDir("/sys/block")
	if err != nil {
		return "unknown"
	}
	var out []string
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, "loop") || strings.HasPrefix(name, "zram") {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/sys/block", name, "device", "model"))
		if err != nil {
			continue
		}
		out = append(out, name+": "+strings.TrimSpace(string(b)))
	}
	if len(out) == 0 {
		return "unknown"
	}
	return strings.Join(out, "; ")
}

func filesystemType(path string) string {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return "unknown"
	}
	switch uint32(st.Type) {
	case 0xEF53:
		return "ext4"
	case 0x58465342:
		return "xfs"
	case 0x9123683E:
		return "btrfs"
	case 0x01021994:
		return "tmpfs"
	case 0x2FC12FC1:
		return "zfs"
	}
	return fmt.Sprintf("magic=0x%x", uint32(st.Type))
}

func vcsRevision() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				return s.Value
			}
		}
	}
	return "unknown"
}

// ---------------------------------------------------------------------------
// Throughput
// ---------------------------------------------------------------------------

type throughputCase struct {
	name       string
	records    int
	size       int
	batch      int
	partitions int32
	acks       int16
	producers  int
}

func (h *harness) throughputSuite(ctx context.Context, scale float64) {
	cases := []throughputCase{
		{"produce-1p-1kb-b1", 20_000, 1024, 1, 1, 1, 4},
		{"produce-1p-1kb-b100", 200_000, 1024, 100, 1, 1, 1},
		{"produce-1p-1kb-b1000", 400_000, 1024, 1000, 1, 1, 1},
		{"produce-1p-100b-b100", 500_000, 100, 100, 1, 1, 1},
		{"produce-1p-10kb-b100", 40_000, 10 * 1024, 100, 1, 1, 1},
		{"produce-4p-1kb-b100", 400_000, 1024, 100, 4, 1, 1},
		{"produce-8p-1kb-b100", 800_000, 1024, 100, 8, 1, 1},
	}
	for i, tc := range cases {
		if scale != 1 {
			tc.records = int(float64(tc.records) * scale)
		}
		if tc.records < 1000 {
			tc.records = 1000
		}
		topic := fmt.Sprintf("bench-%02d", i)
		partitions := tc.partitions
		if err := h.client.CreateTopic(ctx, topic, partitions); err != nil {
			fmt.Fprintf(os.Stderr, "case %s: create: %v\n", tc.name, err)
			continue
		}
		payload := makePayload(tc.size)
		start := time.Now()
		var sent atomic.Int64
		var wg sync.WaitGroup
		per := tc.records / tc.producers
		var errMu sync.Mutex
		var firstErr error
		setErr := func(err error) {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
		for p := 0; p < tc.producers; p++ {
			wg.Add(1)
			n := per
			if p == tc.producers-1 {
				n = tc.records - per*(tc.producers-1)
			}
			go func(n int) {
				defer wg.Done()
				prod := client.NewProducer(h.client, client.ProducerConfig{
					Topic: topic, Acks: tc.acks, BatchSize: tc.batch,
					MaxBatchBytes: 4 << 20, Partitioner: "roundrobin",
				})
				for i := 0; i < n; i++ {
					if err := prod.Send(ctx, nil, payload); err != nil {
						setErr(err)
						return
					}
					sent.Add(1)
				}
				if err := prod.Flush(ctx); err != nil {
					setErr(err)
				}
			}(n)
		}
		wg.Wait()
		elapsed := time.Since(start)
		if firstErr != nil {
			fmt.Fprintf(os.Stderr, "case %s: %v\n", tc.name, firstErr)
			continue
		}
		// Verify that every record is addressable.
		parts, _ := h.client.TopicPartitions(ctx, topic)
		latest, err := h.client.ListOffsets(ctx, topic, parts, -1)
		var stored int64
		for _, off := range latest {
			stored += off
		}
		if err != nil || stored != int64(tc.records) {
			fmt.Fprintf(os.Stderr, "case %s: stored=%d want=%d err=%v\n", tc.name, stored, tc.records, err)
		}
		bytes := int64(tc.records) * int64(tc.size)
		res := result{
			Name: tc.name, Kind: "produce-throughput",
			Params: map[string]any{
				"records": tc.records, "value_bytes": tc.size, "batch_records": tc.batch,
				"partitions": partitions, "acks": tc.acks, "producers": tc.producers,
				"fsync": h.fsync, "data_filesystem": h.report.Meta.Filesystem,
			},
			Metrics: map[string]any{
				"elapsed_seconds":    round(elapsed.Seconds(), 4),
				"records_per_second": round(float64(tc.records)/elapsed.Seconds(), 0),
				"mib_per_second":     round(float64(bytes)/(1<<20)/elapsed.Seconds(), 2),
				"stored_records":     stored,
				"gib_per_second":     round(float64(bytes)/(1<<30)/elapsed.Seconds(), 3),
			},
		}
		h.report.Results = append(h.report.Results, res)
		fmt.Printf("produce %-22s %8.0f rec/s %7.2f MiB/s (%.2fs)\n",
			tc.name, res.Metrics["records_per_second"], res.Metrics["mib_per_second"], elapsed.Seconds())
	}
}

func makePayload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + i%26)
	}
	return b
}

// ---------------------------------------------------------------------------
// Produce latency
// ---------------------------------------------------------------------------

func (h *harness) latencySuite(ctx context.Context, samples int) {
	topic := "lat-produce"
	if err := h.client.CreateTopic(ctx, topic, 1); err != nil {
		fmt.Fprintf(os.Stderr, "latency: %v\n", err)
		return
	}
	prod := client.NewProducer(h.client, client.ProducerConfig{Topic: topic, Acks: 1, BatchSize: 1})
	payload := makePayload(1024)
	// Warmup.
	for i := 0; i < 200; i++ {
		if _, err := prod.ProduceSync(ctx, nil, payload); err != nil {
			fmt.Fprintf(os.Stderr, "latency warmup: %v\n", err)
			return
		}
	}
	durs := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		start := time.Now()
		if _, err := prod.ProduceSync(ctx, nil, payload); err != nil {
			fmt.Fprintf(os.Stderr, "latency: %v\n", err)
			return
		}
		durs = append(durs, time.Since(start))
	}
	p := percentiles(durs)
	res := result{
		Name: "produce-latency-1p-1kb-b1", Kind: "produce-latency",
		Params: map[string]any{
			"samples": samples, "value_bytes": 1024, "batch_records": 1,
			"partitions": 1, "acks": 1, "warmup_records": 200, "fsync": h.fsync,
		},
		Metrics: map[string]any{
			"p50_micros":  round(p.p50.Seconds()*1e6, 1),
			"p95_micros":  round(p.p95.Seconds()*1e6, 1),
			"p99_micros":  round(p.p99.Seconds()*1e6, 1),
			"mean_micros": round(p.mean.Seconds()*1e6, 1),
			"max_micros":  round(p.max.Seconds()*1e6, 1),
		},
	}
	h.report.Results = append(h.report.Results, res)
	fmt.Printf("latency produce p50=%.0fus p95=%.0fus p99=%.0fus\n",
		res.Metrics["p50_micros"], res.Metrics["p95_micros"], res.Metrics["p99_micros"])
}

type pct struct {
	p50, p95, p99, mean, max time.Duration
}

func percentiles(d []time.Duration) pct {
	if len(d) == 0 {
		return pct{}
	}
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	at := func(q float64) time.Duration {
		// Nearest-rank percentile: the smallest value whose position is at
		// least q*N (1-based).
		idx := int(math.Ceil(q*float64(len(s)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(s) {
			idx = len(s) - 1
		}
		return s[idx]
	}
	var sum time.Duration
	for _, v := range s {
		sum += v
	}
	return pct{p50: at(0.50), p95: at(0.95), p99: at(0.99), mean: sum / time.Duration(len(s)), max: s[len(s)-1]}
}

// ---------------------------------------------------------------------------
// End-to-end latency
// ---------------------------------------------------------------------------

func (h *harness) endToEndSuite(ctx context.Context, duration time.Duration, rate int) {
	topic := "lat-e2e"
	if err := h.client.CreateTopic(ctx, topic, 1); err != nil {
		fmt.Fprintf(os.Stderr, "e2e: %v\n", err)
		return
	}
	consumer := client.NewConsumer(h.client, client.ConsumerConfig{
		Topic: topic, Partition: 0, Offset: 0, MaxWait: 20 * time.Millisecond, MaxBytes: 1 << 20,
	})
	if err := consumer.Init(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "e2e: %v\n", err)
		return
	}
	type sample struct {
		lat time.Duration
	}
	samples := make(chan sample, 4096)
	var received atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			msgs, err := consumer.Next(ctx, 100)
			if err != nil {
				return
			}
			for _, m := range msgs {
				var lat time.Duration
				if len(m.Value) >= 8 {
					ns := int64(binary.BigEndian.Uint64(m.Value[:8]))
					lat = time.Duration(time.Now().UnixNano() - ns)
				} else {
					lat = time.Duration(time.Now().UnixMilli()-m.Timestamp) * time.Millisecond
				}
				received.Add(1)
				select {
				case samples <- sample{lat: lat}:
				default:
				}
			}
			if len(msgs) == 0 {
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	prod := client.NewProducer(h.client, client.ProducerConfig{Topic: topic, Acks: 1, BatchSize: 1})
	payload := makePayload(1024)
	total := int(duration.Seconds() * float64(rate))
	interval := time.Second / time.Duration(rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	start := time.Now()
	for i := 0; i < total; i++ {
		<-ticker.C
		binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
		if _, err := prod.ProduceSync(ctx, nil, payload); err != nil {
			fmt.Fprintf(os.Stderr, "e2e produce: %v\n", err)
			break
		}
	}
	prodSendElapsed := time.Since(start)
	// Drain until the consumer has seen everything or 5 seconds pass.
	deadline := time.Now().Add(5 * time.Second)
	for received.Load() < int64(total) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	close(samples)
	var durs []time.Duration
	for s := range samples {
		durs = append(durs, s.lat)
	}
	p := percentiles(durs)
	res := result{
		Name: "e2e-latency-1p-1kb-b1", Kind: "end-to-end-latency",
		Params: map[string]any{
			"target_rate_per_second": rate, "duration_seconds": duration.Seconds(),
			"samples_sent": total, "samples_received": received.Load(),
			"value_bytes": 1024, "partitions": 1, "acks": 1, "fsync": h.fsync,
			"producer_elapsed_seconds": round(prodSendElapsed.Seconds(), 3),
		},
		Metrics: map[string]any{
			"p50_millis":  round(p.p50.Seconds()*1e3, 2),
			"p95_millis":  round(p.p95.Seconds()*1e3, 2),
			"p99_millis":  round(p.p99.Seconds()*1e3, 2),
			"mean_millis": round(p.mean.Seconds()*1e3, 2),
			"max_millis":  round(p.max.Seconds()*1e3, 2),
		},
	}
	h.report.Results = append(h.report.Results, res)
	fmt.Printf("e2e latency p50=%.2fms p95=%.2fms p99=%.2fms (received %d/%d)\n",
		res.Metrics["p50_millis"], res.Metrics["p95_millis"], res.Metrics["p99_millis"],
		received.Load(), total)
}

// ---------------------------------------------------------------------------
// Consumer throughput
// ---------------------------------------------------------------------------

func (h *harness) consumerSuite(ctx context.Context, records int) {
	topic := "consume-bench"
	if err := h.client.CreateTopic(ctx, topic, 4); err != nil {
		fmt.Fprintf(os.Stderr, "consume: %v\n", err)
		return
	}
	payload := makePayload(1024)
	prod := client.NewProducer(h.client, client.ProducerConfig{
		Topic: topic, Acks: 1, BatchSize: 500, MaxBatchBytes: 8 << 20, Partitioner: "roundrobin",
	})
	for i := 0; i < records; i++ {
		if err := prod.Send(ctx, nil, payload); err != nil {
			fmt.Fprintf(os.Stderr, "consume produce: %v\n", err)
			return
		}
	}
	if err := prod.Flush(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "consume flush: %v\n", err)
		return
	}
	parts, _ := h.client.TopicPartitions(ctx, topic)
	var consumed atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for _, part := range parts {
		wg.Add(1)
		go func(part int32) {
			defer wg.Done()
			c := client.NewConsumer(h.client, client.ConsumerConfig{
				Topic: topic, Partition: part, Offset: 0,
				MaxWait: 100 * time.Millisecond, MaxBytes: 8 << 20,
			})
			for consumed.Load() < int64(records) {
				msgs, err := c.Next(ctx, 1000)
				if err != nil {
					return
				}
				if len(msgs) == 0 {
					break
				}
				consumed.Add(int64(len(msgs)))
			}
		}(part)
	}
	wg.Wait()
	elapsed := time.Since(start)
	bytes := int64(consumed.Load()) * 1024
	res := result{
		Name: "consume-4p-1kb", Kind: "consumer-throughput",
		Params: map[string]any{
			"records": records, "value_bytes": 1024, "partitions": len(parts),
			"consumers": len(parts), "max_wait_ms": 100, "fetch_max_bytes": 8 << 20,
		},
		Metrics: map[string]any{
			"records_consumed":   consumed.Load(),
			"elapsed_seconds":    round(elapsed.Seconds(), 4),
			"records_per_second": round(float64(consumed.Load())/elapsed.Seconds(), 0),
			"mib_per_second":     round(float64(bytes)/(1<<20)/elapsed.Seconds(), 2),
		},
	}
	h.report.Results = append(h.report.Results, res)
	fmt.Printf("consume 4p 1kb: %.0f rec/s %.2f MiB/s (%.2fs, %d recs)\n",
		res.Metrics["records_per_second"], res.Metrics["mib_per_second"], elapsed.Seconds(), consumed.Load())
}

// ---------------------------------------------------------------------------
// fsync comparison
// ---------------------------------------------------------------------------

func (h *harness) fsyncSuite(ctx context.Context, baseDir string) {
	dir := filepath.Join(baseDir, "fsync-always")
	cfg := broker.DefaultConfig(dir)
	cfg.Listen = "127.0.0.1:0"
	cfg.Storage.Fsync = storage.FsyncAlways
	b, err := broker.Start(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fsync broker: %v\n", err)
		return
	}
	defer b.Close()
	c, err := client.New(client.Config{
		Brokers: []string{b.Addr()}, ClientID: "fluxbench-fsync",
		DialTimeout: 5 * time.Second, RequestTimeout: 60 * time.Second, PoolSize: 16,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fsync client: %v\n", err)
		return
	}
	defer c.Close()
	if err := c.CreateTopic(ctx, "fsync", 1); err != nil {
		fmt.Fprintf(os.Stderr, "fsync topic: %v\n", err)
		return
	}
	// Throughput with batching.
	payload := makePayload(1024)
	prod := client.NewProducer(c, client.ProducerConfig{Topic: "fsync", Acks: 1, BatchSize: 100, MaxBatchBytes: 4 << 20})
	const records = 20_000
	start := time.Now()
	for i := 0; i < records; i++ {
		if err := prod.Send(ctx, nil, payload); err != nil {
			fmt.Fprintf(os.Stderr, "fsync produce: %v\n", err)
			return
		}
	}
	if err := prod.Flush(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "fsync flush: %v\n", err)
		return
	}
	elapsed := time.Since(start)
	bytes := int64(records) * 1024
	stored := int64(-1)
	if latest, err := c.ListOffsets(ctx, "fsync", []int32{0}, -1); err == nil {
		stored = latest[0]
	}
	if stored != records {
		fmt.Fprintf(os.Stderr, "fsync case stored %d records, wrote %d\n", stored, records)
	}
	h.report.Results = append(h.report.Results, result{
		Name: "produce-1p-1kb-b100-fsync-always", Kind: "produce-throughput",
		Params: map[string]any{
			"records": records, "value_bytes": 1024, "batch_records": 100,
			"partitions": 1, "acks": 1, "fsync": "always",
			"data_filesystem": h.report.Meta.Filesystem,
		},
		Metrics: map[string]any{
			"elapsed_seconds":    round(elapsed.Seconds(), 4),
			"records_per_second": round(float64(records)/elapsed.Seconds(), 0),
			"mib_per_second":     round(float64(bytes)/(1<<20)/elapsed.Seconds(), 2),
			"stored_records":     stored,
		},
	})
	fmt.Printf("produce fsync=always b100: %.0f rec/s %.2f MiB/s\n",
		float64(records)/elapsed.Seconds(), float64(bytes)/(1<<20)/elapsed.Seconds())

	// Single-record latency with fsync on every append.
	lat := client.NewProducer(c, client.ProducerConfig{Topic: "fsync", Acks: 1, BatchSize: 1})
	const samples = 300
	for i := 0; i < 20; i++ {
		if _, err := lat.ProduceSync(ctx, nil, payload); err != nil {
			return
		}
	}
	durs := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		s := time.Now()
		if _, err := lat.ProduceSync(ctx, nil, payload); err != nil {
			fmt.Fprintf(os.Stderr, "fsync latency: %v\n", err)
			return
		}
		durs = append(durs, time.Since(s))
	}
	p := percentiles(durs)
	h.report.Results = append(h.report.Results, result{
		Name: "produce-latency-1p-1kb-b1-fsync-always", Kind: "produce-latency",
		Params: map[string]any{
			"samples": samples, "value_bytes": 1024, "batch_records": 1,
			"partitions": 1, "acks": 1, "fsync": "always",
		},
		Metrics: map[string]any{
			"p50_micros":  round(p.p50.Seconds()*1e6, 1),
			"p95_micros":  round(p.p95.Seconds()*1e6, 1),
			"p99_micros":  round(p.p99.Seconds()*1e6, 1),
			"mean_micros": round(p.mean.Seconds()*1e6, 1),
			"max_micros":  round(p.max.Seconds()*1e6, 1),
		},
	})
	fmt.Printf("latency fsync=always p50=%.0fus p95=%.0fus p99=%.0fus\n",
		p.p50.Seconds()*1e6, p.p95.Seconds()*1e6, p.p99.Seconds()*1e6)
}

func round(v float64, places int) float64 {
	p := 1.0
	for i := 0; i < places; i++ {
		p *= 10
	}
	return float64(int64(v*p+0.5)) / p
}

func printSummary(rs []result) {
	fmt.Println("\nSummary")
	for _, r := range rs {
		switch r.Kind {
		case "produce-throughput":
			fmt.Printf("  %-40s %10.0f rec/s %8.2f MiB/s\n", r.Name, r.Metrics["records_per_second"], r.Metrics["mib_per_second"])
		case "consumer-throughput":
			fmt.Printf("  %-40s %10.0f rec/s %8.2f MiB/s\n", r.Name, r.Metrics["records_per_second"], r.Metrics["mib_per_second"])
		case "produce-latency":
			fmt.Printf("  %-40s p50 %.0fus p95 %.0fus p99 %.0fus\n", r.Name, r.Metrics["p50_micros"], r.Metrics["p95_micros"], r.Metrics["p99_micros"])
		case "end-to-end-latency":
			fmt.Printf("  %-40s p50 %.2fms p95 %.2fms p99 %.2fms\n", r.Name, r.Metrics["p50_millis"], r.Metrics["p95_millis"], r.Metrics["p99_millis"])
		}
	}
}

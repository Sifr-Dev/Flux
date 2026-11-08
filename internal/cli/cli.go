// Package cli implements the flux command-line interface.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Sifr-Dev/Flux/internal/broker"
	"github.com/Sifr-Dev/Flux/internal/client"
	"github.com/Sifr-Dev/Flux/internal/protocol"
	"github.com/Sifr-Dev/Flux/internal/storage"
)

// Version is the Flux release version. Release builds override it with
// -ldflags "-X github.com/Sifr-Dev/Flux/internal/cli.Version=<version>".
var Version = "1.0.0"

// Run dispatches a CLI invocation and returns a process exit code.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) < 2 {
		usage(stderr)
		return 2
	}
	cmd := args[1]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	switch cmd {
	case "broker":
		return runBroker(args[2:], stdout, stderr)
	case "topic":
		return runTopic(fs, args[2:], stdout, stderr)
	case "produce":
		return runProduce(fs, args[2:], stdout, stderr)
	case "consume":
		return runConsume(fs, args[2:], stdout, stderr)
	case "groups":
		return runGroups(fs, args[2:], stdout, stderr)
	case "version":
		fmt.Fprintf(stdout, "flux %s\n", Version)
		return 0
	case "-h", "--help", "help":
		usage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "flux: unknown command %q\n\n", cmd)
		usage(stderr)
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `flux - a Kafka-protocol event streaming broker

Usage:
  flux broker [flags]
  flux topic create|list|describe [flags]
  flux produce [flags]
  flux consume [flags]
  flux groups list|describe|offsets [flags]
  flux version

Run "flux <command> -h" for command flags.
`)
}

func runBroker(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("broker", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "127.0.0.1:9092", "TCP listen address")
	dataDir := fs.String("data-dir", "./flux-data", "data directory")
	nodeID := fs.Int("node-id", 1, "broker node id")
	advertise := fs.String("advertise-host", "", "host advertised to clients")
	fsync := fs.String("fsync", "interval", "fsync policy: always, interval, never")
	fsyncInterval := fs.Duration("fsync-interval", 100*time.Millisecond, "fsync interval")
	segmentMB := fs.Int64("segment-mb", 64, "segment size in MiB")
	indexBytes := fs.Int64("index-interval-bytes", 4096, "sparse index interval in bytes")
	retentionBytes := fs.Int64("retention-bytes", 0, "size retention in bytes (0 = disabled)")
	retentionHours := fs.Float64("retention-hours", 0, "time retention in hours (0 = disabled)")
	autoCreate := fs.Bool("auto-create", true, "auto-create topics on metadata requests")
	partitions := fs.Int("default-partitions", 1, "default partition count for auto-created topics")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg := broker.DefaultConfig(*dataDir)
	cfg.Listen = *listen
	cfg.NodeID = int32(*nodeID)
	cfg.AdvertiseHost = *advertise
	cfg.AutoCreate = *autoCreate
	cfg.DefaultPartitions = int32(*partitions)
	cfg.Storage.Fsync = storage.FsyncPolicy(*fsync)
	cfg.Storage.FsyncInterval = *fsyncInterval
	cfg.Storage.SegmentBytes = *segmentMB << 20
	cfg.Storage.IndexIntervalBytes = *indexBytes
	cfg.Storage.RetentionBytes = *retentionBytes
	if *retentionHours > 0 {
		cfg.Storage.RetentionTime = time.Duration(*retentionHours * float64(time.Hour))
	}
	cfg.Logf = func(format string, args ...any) {
		fmt.Fprintf(stderr, "%s %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, args...))
	}
	b, err := broker.Start(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "flux broker: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "flux broker %s listening on %s (advertised %s), data %s\n", Version, b.ListenAddr(), b.Addr(), *dataDir)
	if f, ok := stdout.(*os.File); ok {
		_ = f.Sync()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	fmt.Fprintln(stderr, "shutting down")
	if err := b.Close(); err != nil {
		fmt.Fprintf(stderr, "close: %v\n", err)
		return 1
	}
	return 0
}

func connect(brokerAddr, clientID string) (*client.Client, error) {
	cfg := client.DefaultConfig(brokerAddr)
	if clientID != "" {
		cfg.ClientID = clientID
	}
	return client.New(cfg)
}

func runTopic(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: flux topic create|list|describe [flags]")
		return 2
	}
	sub := args[0]
	fs = flag.NewFlagSet("topic "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokerAddr := fs.String("broker", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic name")
	partitions := fs.Int("partitions", 1, "partition count")
	format := fs.String("format", "table", "output format: table or json")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	c, err := connect(*brokerAddr, "flux-cli")
	if err != nil {
		fmt.Fprintf(stderr, "flux topic: %v\n", err)
		return 1
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	switch sub {
	case "create":
		if *topic == "" {
			fmt.Fprintln(stderr, "flux topic create: --topic required")
			return 2
		}
		if err := c.CreateTopic(ctx, *topic, int32(*partitions)); err != nil {
			fmt.Fprintf(stderr, "flux topic create: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "created topic %s with %d partition(s)\n", *topic, *partitions)
		return 0
	case "list":
		names, err := c.ListTopics(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "flux topic list: %v\n", err)
			return 1
		}
		if *format == "json" {
			_ = json.NewEncoder(stdout).Encode(names)
			return 0
		}
		for _, n := range names {
			fmt.Fprintln(stdout, n)
		}
		return 0
	case "describe":
		if *topic == "" {
			fmt.Fprintln(stderr, "flux topic describe: --topic required")
			return 2
		}
		d, err := c.DescribeTopic(ctx, *topic)
		if err != nil {
			fmt.Fprintf(stderr, "flux topic describe: %v\n", err)
			return 1
		}
		if *format == "json" {
			_ = json.NewEncoder(stdout).Encode(d)
			return 0
		}
		fmt.Fprintf(stdout, "topic %s\n", d.Name)
		fmt.Fprintln(stdout, "partition  leader  earliest  latest  lag")
		for _, p := range d.Partitions {
			fmt.Fprintf(stdout, "%d          %d       %d        %d     %d\n", p.Partition, p.Leader, p.Earliest, p.Latest, p.Lag)
		}
		return 0
	default:
		fmt.Fprintf(stderr, "flux topic: unknown subcommand %q\n", sub)
		return 2
	}
}

func runProduce(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	fs = flag.NewFlagSet("produce", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokerAddr := fs.String("broker", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic name")
	key := fs.String("key", "", "record key")
	value := fs.String("value", "", "record value (default: generated payload)")
	count := fs.Int("count", 1, "number of records")
	size := fs.Int("size", 0, "generated value size in bytes (when --value is empty)")
	acks := fs.String("acks", "1", "acks: 0, 1 or all")
	batchSize := fs.Int("batch-size", 100, "records per produce batch")
	idempotent := fs.Bool("idempotent", false, "enable idempotent producer sequence tracking")
	rate := fs.Int("rate", 0, "target records per second (0 = unthrottled)")
	format := fs.String("format", "text", "output format: text or json")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *topic == "" {
		fmt.Fprintln(stderr, "flux produce: --topic required")
		return 2
	}
	var ackCode int16
	switch *acks {
	case "0":
		ackCode = 0
	case "1":
		ackCode = 1
	case "all", "-1":
		ackCode = -1
	default:
		fmt.Fprintf(stderr, "flux produce: invalid --acks %q\n", *acks)
		return 2
	}
	if *idempotent && ackCode != -1 {
		fmt.Fprintln(stderr, "flux produce: --idempotent requires --acks all (Kafka only enables idempotence with acks=all)")
		return 2
	}
	payload := []byte(*value)
	if len(payload) == 0 && *size > 0 {
		payload = make([]byte, *size)
		for i := range payload {
			payload[i] = byte('a' + i%26)
		}
	}
	c, err := connect(*brokerAddr, "flux-producer")
	if err != nil {
		fmt.Fprintf(stderr, "flux produce: %v\n", err)
		return 1
	}
	defer c.Close()
	p := client.NewProducer(c, client.ProducerConfig{
		Topic: *topic, Acks: ackCode, BatchSize: *batchSize, Idempotent: *idempotent,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	defer signal.Stop(sig)
	go func() {
		select {
		case <-sig:
			cancel()
		case <-ctx.Done():
		}
	}()
	start := time.Now()
	var sent int
	var bytes int
	var rateTicker *time.Ticker
	if *rate > 0 {
		interval := time.Second / time.Duration(*rate)
		rateTicker = time.NewTicker(interval)
		defer rateTicker.Stop()
	}
produceLoop:
	for i := 0; i < *count; i++ {
		if rateTicker != nil {
			select {
			case <-rateTicker.C:
			case <-ctx.Done():
				break produceLoop
			}
		}
		if err := p.Send(ctx, []byte(*key), payload); err != nil {
			fmt.Fprintf(stderr, "flux produce: %v\n", err)
			return 1
		}
		sent++
		bytes += len(payload) + len(*key)
	}
	if err := p.Flush(ctx); err != nil {
		fmt.Fprintf(stderr, "flux produce: %v\n", err)
		return 1
	}
	elapsed := time.Since(start)
	mbps := 0.0
	if elapsed > 0 {
		mbps = float64(bytes) / (1 << 20) / elapsed.Seconds()
	}
	if *format == "json" {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"topic": *topic, "records": sent, "bytes": bytes,
			"elapsed_seconds": elapsed.Seconds(), "records_per_second": float64(sent) / elapsed.Seconds(),
			"mb_per_second": mbps, "acks": *acks, "batch_size": *batchSize,
		})
		return 0
	}
	fmt.Fprintf(stdout, "produced %d records, %d bytes in %s (%.0f rec/s, %.2f MiB/s)\n",
		sent, bytes, elapsed.Round(time.Millisecond), float64(sent)/elapsed.Seconds(), mbps)
	return 0
}

func parseStart(s string) (int64, error) {
	switch strings.ToLower(s) {
	case "earliest", "beginning":
		return -2, nil
	case "latest", "end":
		return -1, nil
	}
	if strings.HasPrefix(s, "timestamp:") {
		var ts int64
		if _, err := fmt.Sscanf(strings.TrimPrefix(s, "timestamp:"), "%d", &ts); err != nil {
			return 0, fmt.Errorf("invalid timestamp %q", s)
		}
		return ts, nil
	}
	var off int64
	if _, err := fmt.Sscanf(s, "%d", &off); err == nil {
		return off, nil
	}
	return 0, fmt.Errorf("invalid offset %q", s)
}

func runConsume(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	fs = flag.NewFlagSet("consume", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokerAddr := fs.String("broker", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic name")
	group := fs.String("group", "", "consumer group (empty = partition consumer)")
	partition := fs.Int("partition", 0, "partition for non-group consumption")
	from := fs.String("from", "earliest", "earliest, latest, offset number, or timestamp:<ms>")
	max := fs.Int("max", 0, "stop after this many records (0 = unlimited)")
	follow := fs.Bool("follow", true, "wait for new records")
	timeout := fs.Duration("timeout", 3*time.Second, "idle timeout when not following")
	commitEvery := fs.Int("commit-every", 1000, "commit offsets every N records in group mode")
	assignor := fs.String("assignor", "range", "group assignor: range or sticky")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *topic == "" {
		fmt.Fprintln(stderr, "flux consume: --topic required")
		return 2
	}
	start, err := parseStart(*from)
	if err != nil {
		fmt.Fprintf(stderr, "flux consume: %v\n", err)
		return 2
	}
	c, err := connect(*brokerAddr, "flux-consumer")
	if err != nil {
		fmt.Fprintf(stderr, "flux consume: %v\n", err)
		return 1
	}
	defer c.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sig)
	go func() {
		select {
		case <-sig:
			cancel()
		case <-ctx.Done():
		}
	}()

	printMsg := func(m client.Message) {
		fmt.Fprintf(stdout, "%s\t%d\t%d\t%s\t%s\n", m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))
	}

	if *group != "" {
		gcfg := client.DefaultGroupConsumerConfig(*group, *topic)
		gcfg.StartFrom = start
		gcfg.Assignor = *assignor
		g := client.NewGroupConsumer(c, gcfg)
		if err := g.Start(ctx); err != nil {
			fmt.Fprintf(stderr, "flux consume: join: %v\n", err)
			return 1
		}
		defer g.Close(context.Background())
		return consumeGroup(ctx, g, stdout, stderr, *max, *follow, *timeout, *commitEvery, printMsg)
	}

	cfg := client.ConsumerConfig{Topic: *topic, Partition: int32(*partition), Offset: start}
	consumer := client.NewConsumer(c, cfg)
	if err := consumer.Init(ctx); err != nil {
		fmt.Fprintf(stderr, "flux consume: %v\n", err)
		return 1
	}
	return consumeSimple(ctx, consumer, stdout, stderr, *max, *follow, *timeout, printMsg)
}

func consumeGroup(ctx context.Context, g *client.GroupConsumer, stdout, stderr io.Writer, max int, follow bool, timeout time.Duration, commitEvery int, printMsg func(client.Message)) int {
	total := 0
	lastData := time.Now()
	for {
		if max > 0 && total >= max {
			break
		}
		limit := 500
		if max > 0 && max-total < limit {
			limit = max - total
		}
		msgs, err := g.Poll(ctx, limit)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				break
			}
			fmt.Fprintf(stderr, "flux consume: poll: %v\n", err)
			return 1
		}
		if len(msgs) == 0 {
			if !follow && time.Since(lastData) > timeout {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
			if !follow {
				continue
			}
			continue
		}
		lastData = time.Now()
		for _, m := range msgs {
			printMsg(m)
			total++
			if max > 0 && total >= max {
				break
			}
		}
		if commitEvery > 0 && total%commitEvery == 0 {
			_ = g.Commit(ctx)
		}
	}
	if err := g.Commit(context.Background()); err != nil {
		fmt.Fprintf(stderr, "flux consume: commit: %v\n", err)
	}
	_ = stdout
	return 0
}

func consumeSimple(ctx context.Context, c *client.Consumer, stdout, stderr io.Writer, max int, follow bool, timeout time.Duration, printMsg func(client.Message)) int {
	total := 0
	lastData := time.Now()
	for {
		if max > 0 && total >= max {
			return 0
		}
		msgs, err := c.Next(ctx, 500)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return 0
			}
			fmt.Fprintf(stderr, "flux consume: %v\n", err)
			return 1
		}
		if len(msgs) == 0 {
			if !follow && time.Since(lastData) > timeout {
				return 0
			}
			select {
			case <-ctx.Done():
				return 0
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		lastData = time.Now()
		for _, m := range msgs {
			printMsg(m)
			total++
			if max > 0 && total >= max {
				return 0
			}
		}
	}
}

func runGroups(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: flux groups list|describe|offsets [flags]")
		return 2
	}
	sub := args[0]
	fs = flag.NewFlagSet("groups "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokerAddr := fs.String("broker", "127.0.0.1:9092", "broker address")
	group := fs.String("group", "", "group id")
	format := fs.String("format", "text", "output format: text or json")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	c, err := connect(*brokerAddr, "flux-cli")
	if err != nil {
		fmt.Fprintf(stderr, "flux groups: %v\n", err)
		return 1
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	switch sub {
	case "list":
		groups, err := c.ListGroups(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "flux groups list: %v\n", err)
			return 1
		}
		if *format == "json" {
			_ = json.NewEncoder(stdout).Encode(groups)
			return 0
		}
		if len(groups) == 0 {
			fmt.Fprintln(stdout, "(no groups)")
			return 0
		}
		fmt.Fprintln(stdout, "group\tprotocol")
		for _, g := range groups {
			fmt.Fprintf(stdout, "%s\t%s\n", g.GroupID, g.ProtocolType)
		}
		return 0
	case "describe":
		if *group == "" {
			fmt.Fprintln(stderr, "flux groups describe: --group required")
			return 2
		}
		ds, err := c.DescribeGroups(ctx, []string{*group})
		if err != nil {
			fmt.Fprintf(stderr, "flux groups describe: %v\n", err)
			return 1
		}
		if len(ds) == 0 {
			fmt.Fprintf(stderr, "group %s not found\n", *group)
			return 1
		}
		d := ds[0]
		if *format == "json" {
			_ = json.NewEncoder(stdout).Encode(d)
			return 0
		}
		fmt.Fprintf(stdout, "group %s state=%s protocol=%s members=%d\n", d.GroupID, d.State, d.Protocol, len(d.Members))
		for _, m := range d.Members {
			fmt.Fprintf(stdout, "  member %s client=%s host=%s\n", m.MemberID, m.ClientID, m.ClientHost)
		}
		return 0
	case "offsets":
		if *group == "" {
			fmt.Fprintln(stderr, "flux groups offsets: --group required")
			return 2
		}
		names, err := c.ListTopics(ctx)
		if err != nil {
			fmt.Fprintf(stderr, "flux groups offsets: %v\n", err)
			return 1
		}
		type row struct {
			Topic     string `json:"topic"`
			Partition int32  `json:"partition"`
			Offset    int64  `json:"offset"`
		}
		var rows []row
		for _, topic := range names {
			ids, err := c.TopicPartitions(ctx, topic)
			if err != nil {
				continue
			}
			offs, err := c.CommittedOffset(ctx, *group, topic, ids)
			if err != nil {
				continue
			}
			for _, p := range ids {
				if off, ok := offs[p]; ok && off >= 0 {
					rows = append(rows, row{Topic: topic, Partition: p, Offset: off})
				}
			}
		}
		if *format == "json" {
			_ = json.NewEncoder(stdout).Encode(rows)
			return 0
		}
		for _, r := range rows {
			fmt.Fprintf(stdout, "%s\t%d\t%d\n", r.Topic, r.Partition, r.Offset)
		}
		return 0
	default:
		fmt.Fprintf(stderr, "flux groups: unknown subcommand %q\n", sub)
		return 2
	}
}

var _ = protocol.ErrNone

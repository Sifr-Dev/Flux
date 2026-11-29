package broker_test

// This file is an interoperability test: it drives Flux with franz-go, an
// independent, widely used Kafka client. It is deliberately separate from the
// in-repo client so encoder and decoder bugs cannot cancel each other out.
//
// franz-go is a test-only dependency. The broker, client and CLI do not import
// it.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Sifr-Dev/Flux/internal/broker"
)

func startInteropBroker(t *testing.T) *broker.Broker {
	t.Helper()
	cfg := broker.DefaultConfig(t.TempDir())
	cfg.Listen = "127.0.0.1:0"
	cfg.AutoCreate = true
	cfg.DefaultPartitions = 3
	cfg.Groups.MinSessionTimeout = time.Second
	cfg.Groups.MaxSessionTimeout = time.Minute
	cfg.Groups.ReapInterval = 200 * time.Millisecond
	cfg.Groups.InitialRebalanceDelay = 200 * time.Millisecond
	b, err := broker.Start(cfg)
	if err != nil {
		t.Fatalf("start broker: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func newInteropClient(t *testing.T, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatalf("franz-go client: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// TestFranzGoProduceFetch verifies Produce, Metadata, ApiVersions, ListOffsets
// and Fetch against an independent client, including idempotent production
// (franz-go is idempotent by default).
func TestFranzGoProduceFetch(t *testing.T) {
	b := startInteropBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	prod := newInteropClient(t,
		kgo.SeedBrokers(b.Addr()),
		kgo.AllowAutoTopicCreation(),
		kgo.DefaultProduceTopic("interop"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Flux does not implement compression; ask franz-go for plain batches.
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	const records = 300
	var rs []*kgo.Record
	for i := 0; i < records; i++ {
		rs = append(rs, &kgo.Record{
			Topic:     "interop",
			Partition: int32(i % 3),
			Key:       []byte(fmt.Sprintf("k-%03d", i)),
			Value:     []byte(fmt.Sprintf("value-%03d", i)),
		})
	}
	if err := prod.ProduceSync(ctx, rs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	cons := newInteropClient(t,
		kgo.SeedBrokers(b.Addr()),
		kgo.ConsumeTopics("interop"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(200*time.Millisecond),
	)
	seen := make(map[string]bool, records)
	perPartition := make(map[int32]int)
	deadline := time.Now().Add(30 * time.Second)
	for len(seen) < records && time.Now().Before(deadline) {
		fetches := cons.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("fetch: %v", errs)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			seen[string(r.Value)] = true
			perPartition[r.Partition]++
		})
	}
	if len(seen) != records {
		t.Fatalf("read %d/%d records", len(seen), records)
	}
	if len(perPartition) != 3 {
		t.Fatalf("records landed on %d partitions, want 3: %v", len(perPartition), perPartition)
	}
}

// TestFranzGoConsumerGroup runs a real group member through FindCoordinator,
// JoinGroup, SyncGroup, Fetch, OffsetCommit and LeaveGroup.
func TestFranzGoConsumerGroup(t *testing.T) {
	b := startInteropBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	prod := newInteropClient(t,
		kgo.SeedBrokers(b.Addr()),
		kgo.AllowAutoTopicCreation(),
		kgo.DefaultProduceTopic("grouped"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	const records = 120
	for i := 0; i < records; i++ {
		if err := prod.ProduceSync(ctx, &kgo.Record{
			Topic:     "grouped",
			Partition: int32(i % 3),
			Value:     []byte(fmt.Sprintf("g-%03d", i)),
		}).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	newGroupClient := func(group string) *kgo.Client {
		return newInteropClient(t,
			kgo.SeedBrokers(b.Addr()),
			kgo.ConsumerGroup(group),
			kgo.ConsumeTopics("grouped"),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.SessionTimeout(10*time.Second),
			kgo.HeartbeatInterval(time.Second),
			kgo.RebalanceTimeout(20*time.Second),
			kgo.FetchMaxWait(200*time.Millisecond),
			kgo.DisableAutoCommit(),
		)
	}

	g1 := newGroupClient("interop-group")
	seen := make(map[string]bool, records)
	deadline := time.Now().Add(45 * time.Second)
	for len(seen) < records && time.Now().Before(deadline) {
		fetches := g1.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("group fetch: %v", errs)
		}
		fetches.EachRecord(func(r *kgo.Record) { seen[string(r.Value)] = true })
	}
	if len(seen) != records {
		t.Fatalf("group read %d/%d records", len(seen), records)
	}
	if err := g1.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	g1.Close()

	// A fresh member of the same group must resume from the committed offsets
	// rather than re-reading everything. PollFetches blocks until data arrives,
	// so the observation window is bounded with a context deadline; hitting it
	// with zero records is the success case.
	g2 := newGroupClient("interop-group")
	defer g2.Close()
	pollCtx, pollCancel := context.WithTimeout(ctx, 4*time.Second)
	fetches := g2.PollFetches(pollCtx)
	pollCancel()
	for _, fe := range fetches.Errors() {
		if !errors.Is(fe.Err, context.DeadlineExceeded) {
			t.Fatalf("resume fetch: %v", fe)
		}
	}
	extra := 0
	fetches.EachRecord(func(*kgo.Record) { extra++ })
	if extra != 0 {
		t.Fatalf("resumed member re-read %d already committed records", extra)
	}
}

// TestFranzGoConcurrentProduce uses several franz-go producer connections to
// check that concurrent Produce requests against one partition serialize
// correctly.
func TestFranzGoConcurrentProduce(t *testing.T) {
	b := startInteropBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const producers, per = 4, 100
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			cl := newInteropClient(t,
				kgo.SeedBrokers(b.Addr()),
				kgo.AllowAutoTopicCreation(),
				kgo.DefaultProduceTopic("parallel"),
				kgo.RequiredAcks(kgo.AllISRAcks()),
				kgo.ProducerBatchCompression(kgo.NoCompression()),
			)
			for i := 0; i < per; i++ {
				if err := cl.ProduceSync(ctx, &kgo.Record{
					Topic: "parallel", Key: []byte("same"), Value: []byte("v"),
				}).FirstErr(); err != nil {
					t.Errorf("producer %d record %d: %v", p, i, err)
					return
				}
			}
		}(p)
	}
	wg.Wait()
	cons := newInteropClient(t,
		kgo.SeedBrokers(b.Addr()),
		kgo.ConsumeTopics("parallel"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	want := producers * per
	got := 0
	deadline := time.Now().Add(30 * time.Second)
	for got < want && time.Now().Before(deadline) {
		fetches := cons.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("fetch: %v", errs)
		}
		fetches.EachRecord(func(*kgo.Record) { got++ })
	}
	if got != want {
		t.Fatalf("read %d/%d records", got, want)
	}
}
